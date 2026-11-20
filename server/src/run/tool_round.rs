//! Executes one logical round of Tool calls and results.
use std::{collections::HashSet, time::Duration};

use tokio_util::sync::CancellationToken;

use crate::{
    model::{CheckpointId, PreparedRun, ToolCall, ToolResult, ToolRoundAssistant, ToolRoundId},
    store::Store,
};

use super::{
    CommitBarrier, CommitCause, MessageBatch, MessagesCommitted, RunCommand, RunEvent, RunFailure,
    RunOutcome, RunPort,
};

/// 客户端执行工具的正常跨度从毫秒级（grep/sed）到分钟级（测试、构建脚本）。
/// 超过该时长仍无任何结果回报时，多半不是工具在慢跑，而是客户端 agent
/// 执行管线被挂住（曾观察到全部并行会话同时冻结十余分钟）——这时服务端
/// 若保持静默，使用者只能看到 endless preparing，无从定位。看门狗只告警
/// 不干预：轮次照常等待，绝不替代或取消工具执行。
const TOOL_RESULT_WATCHDOG: Duration = Duration::from_secs(120);

fn watchdog_interval() -> Duration {
    if cfg!(test) {
        Duration::from_millis(50)
    } else {
        TOOL_RESULT_WATCHDOG
    }
}

pub(super) struct ToolRound {
    pub id: ToolRoundId,
    pub assistant: ToolRoundAssistant,
    pub calls: Vec<ToolCall>,
    pub recovered_started_at_ms: Option<u64>,
}

pub(super) async fn execute(
    store: &Store,
    prepared: &PreparedRun,
    client: &mut RunPort,
    cancellation: &CancellationToken,
    mut checkpoint: CheckpointId,
    round: ToolRound,
    insertions: Vec<MessageBatch>,
) -> std::result::Result<CheckpointId, RunOutcome> {
    let ToolRound {
        id: round_id,
        assistant,
        calls,
        recovered_started_at_ms,
    } = round;
    store
        .create_tool_round(
            &round_id,
            &prepared.run_id,
            checkpoint,
            &assistant,
            &calls,
            recovered_started_at_ms,
        )
        .await
        .map_err(failed)?;
    tracing::info!(
        round_id = %round_id,
        checkpoint_id = checkpoint.0,
        calls = calls.len(),
        "tool round started"
    );
    send(
        client,
        RunEvent::MessagesCommitted(MessagesCommitted {
            checkpoint_id: checkpoint,
            tool_round_version: 0,
            cause: CommitCause::ToolRoundStarted(round_id.clone()),
            barrier: CommitBarrier::None,
        }),
    )
    .await?;
    send(
        client,
        RunEvent::ExecuteToolRound {
            round_id: round_id.clone(),
            calls: calls.clone(),
        },
    )
    .await?;

    let mut remaining = calls.len();
    let mut completed_call_ids = HashSet::new();
    let mut pending_insertions = insertions;
    let pending_names: Vec<String> = calls.iter().map(|call| call.name.clone()).collect();
    let mut stalled_intervals: u32 = 0;
    while remaining > 0 {
        let command = tokio::select! {
            _ = cancellation.cancelled() => return Err(RunOutcome::Cancelled),
            _ = tokio::time::sleep(watchdog_interval()) => {
                stalled_intervals += 1;
                tracing::warn!(
                    run_id = %prepared.run_id,
                    conversation_id = %prepared.conversation_id,
                    round_id = %round_id,
                    pending_calls = ?pending_names,
                    pending_count = remaining,
                    stalled_for_s = u64::from(stalled_intervals) * watchdog_interval().as_secs(),
                    "tool round still awaiting client results; client agent pipeline may be wedged"
                );
                continue;
            }
            command = client.commands.recv() => command,
        };
        stalled_intervals = 0;
        match command {
            Some(RunCommand::ToolResult(result)) => {
                let call_id = result.call_id.clone();
                if completed_call_ids.contains(&call_id) {
                    continue;
                }
                let committed = store
                    .commit_tool_result(
                        &prepared.conversation_id,
                        &prepared.run_id,
                        &round_id,
                        &result,
                    )
                    .await
                    .map_err(failed)?;
                checkpoint = committed.checkpoint_id;
                completed_call_ids.insert(call_id.clone());
                tracing::info!(
                    round_id = %round_id,
                    call_id,
                    checkpoint_id = checkpoint.0,
                    tool_round_version = committed.tool_round_version,
                    completion_seq = committed.completion_seq,
                    settled = committed.settled,
                    "tool result committed"
                );
                remaining -= 1;
                let (barrier, ready) = if committed.settled {
                    let (barrier, ready) = CommitBarrier::before_continue();
                    (barrier, Some(ready))
                } else {
                    (CommitBarrier::None, None)
                };
                send(
                    client,
                    RunEvent::MessagesCommitted(MessagesCommitted {
                        checkpoint_id: checkpoint,
                        tool_round_version: committed.tool_round_version,
                        cause: CommitCause::ToolResult {
                            call_id,
                            interrupted: false,
                        },
                        barrier,
                    }),
                )
                .await?;
                if let Some(ready) = ready {
                    super::engine::wait_for_state_ready(ready, cancellation).await?;
                }
            }
            Some(RunCommand::BreakMessages(messages)) => {
                for call in calls
                    .iter()
                    .filter(|call| !completed_call_ids.contains(&call.call_id))
                {
                    let result = ToolResult {
                        call_id: call.call_id.clone(),
                        content: "Tool execution was interrupted by a newer user message.".into(),
                        is_error: true,
                        image: None,
                    };
                    let committed = store
                        .commit_tool_result(
                            &prepared.conversation_id,
                            &prepared.run_id,
                            &round_id,
                            &result,
                        )
                        .await
                        .map_err(failed)?;
                    checkpoint = committed.checkpoint_id;
                    let (barrier, ready) = if committed.settled {
                        let (barrier, ready) = CommitBarrier::before_continue();
                        (barrier, Some(ready))
                    } else {
                        (CommitBarrier::None, None)
                    };
                    send(
                        client,
                        RunEvent::MessagesCommitted(MessagesCommitted {
                            checkpoint_id: checkpoint,
                            tool_round_version: committed.tool_round_version,
                            cause: CommitCause::ToolResult {
                                call_id: call.call_id.clone(),
                                interrupted: true,
                            },
                            barrier,
                        }),
                    )
                    .await?;
                    if let Some(ready) = ready {
                        super::engine::wait_for_state_ready(ready, cancellation).await?;
                    }
                }
                checkpoint = super::messages::append_batches(
                    store,
                    prepared,
                    client,
                    cancellation,
                    checkpoint,
                    pending_insertions,
                )
                .await?
                .0;
                checkpoint = super::messages::append_batches(
                    store,
                    prepared,
                    client,
                    cancellation,
                    checkpoint,
                    vec![messages],
                )
                .await?
                .0;
                return Ok(checkpoint);
            }
            Some(RunCommand::InsertMessages(insertion)) => pending_insertions.push(insertion),
            Some(RunCommand::Cancel) => return Err(RunOutcome::Cancelled),
            None => return Err(client_failure()),
        }
    }
    checkpoint = super::messages::append_batches(
        store,
        prepared,
        client,
        cancellation,
        checkpoint,
        pending_insertions,
    )
    .await?
    .0;
    Ok(checkpoint)
}

async fn send(client: &RunPort, event: RunEvent) -> std::result::Result<(), RunOutcome> {
    client
        .events
        .send(event)
        .await
        .map_err(|_| client_failure())
}

fn failed(error: crate::Error) -> RunOutcome {
    RunOutcome::Failed(error.into())
}

fn client_failure() -> RunOutcome {
    RunOutcome::Failed(RunFailure::Client("client event channel closed".into()))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio_util::sync::CancellationToken;

    use crate::model::{
        ConversationId, ModelSpec, PreparedRun, PromptSpec, RunAction, RunId, RunKind, ToolCall,
        ToolResult, ToolRoundAssistant, ToolRoundId,
    };
    use crate::store::Store;

    use super::super::{CommitCause, RunEvent};
    use super::*;

    /// 看门狗只告警不干预：客户端迟迟不回报期间轮次必须保持等待，
    /// 迟到的工具结果照常落库并让轮次正常收尾。
    #[tokio::test]
    async fn stalled_round_survives_the_watchdog_and_settles_late_results() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("test.db").display()
        ))
        .await
        .unwrap();
        let conversation_id = ConversationId::new("watchdog-conversation");
        let run_id = RunId::new("watchdog-run");
        let base_checkpoint = store.ensure_conversation(&conversation_id).await.unwrap();
        let prepared = PreparedRun {
            run_id: run_id.clone(),
            cursor_request_id: None,
            conversation_id: conversation_id.clone(),
            kind: RunKind::Root,
            model: ModelSpec::new("watchdog-model"),
            prompt: PromptSpec {
                instructions: String::new(),
                tools: Vec::new(),
            },
            initial_messages: Vec::new(),
            action: RunAction::Start,
            base_checkpoint_id: base_checkpoint,
        };
        let claimed = store.claim_run(&prepared).await.unwrap();

        let (mut client, mut session, handle) = super::super::port::channel(run_id.clone(), 16);
        let cancellation = CancellationToken::new();
        let round = ToolRound {
            id: ToolRoundId::new(format!("{}:round:0", run_id.as_str())),
            assistant: ToolRoundAssistant {
                text: String::new(),
                thinking: String::new(),
                model_call_id: "model-call".into(),
                replay_state: None,
            },
            calls: vec![ToolCall {
                index: 0,
                call_id: "watchdog-call".into(),
                model_call_id: "model-call".into(),
                name: "Shell".into(),
                arguments_text: String::new(),
                arguments: serde_json::json!({}),
                argument_error: None,
            }],
            recovered_started_at_ms: None,
        };

        let mut execution = Box::pin(execute(
            &store,
            &prepared,
            &mut client,
            &cancellation,
            claimed.head_checkpoint_id,
            round,
            Vec::new(),
        ));

        // 测试配置下看门狗间隔 50ms；跨过三个间隔后轮次必须仍在等待而非失败返回。
        let still_waiting = tokio::time::timeout(Duration::from_millis(180), execution.as_mut())
            .await
            .is_err();
        assert!(still_waiting, "watchdog must not abort a stalled round");

        handle
            .tool_result(ToolResult {
                call_id: "watchdog-call".into(),
                content: "late result".into(),
                is_error: false,
                image: None,
            })
            .await;

        // 事件泵：扮演真实 adapter，完成 BeforeContinue 屏障让轮次收尾。
        let pump = tokio::spawn(async move {
            while let Some(event) = session.events.recv().await {
                if let RunEvent::MessagesCommitted(committed) = event {
                    committed.barrier.complete(Ok(()));
                    if let CommitCause::ToolResult { call_id, .. } = committed.cause {
                        return call_id;
                    }
                }
            }
            panic!("event channel closed before the tool result was committed");
        });

        timeout(execution.as_mut())
            .await
            .expect("round must settle once the late result arrives")
            .expect("round must complete successfully");
        let call_id = pump.await.unwrap();
        assert_eq!(call_id, "watchdog-call");
    }

    fn timeout<F: std::future::Future>(
        future: F,
    ) -> impl std::future::Future<Output = Result<F::Output, tokio::time::error::Elapsed>> {
        tokio::time::timeout(Duration::from_secs(2), future)
    }
}
