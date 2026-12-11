//! Tracks running Tool executions and coordinates cancellation and cleanup.
use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc,
    },
};

use tokio::sync::Mutex;

use crate::{
    cursor::protocol::proto::agent::v1 as pb,
    model::{SubagentKind, ToolCall},
    store::GeneralPurposeModelMode,
    Error, Result,
};

use super::edit::EditWrite;

#[derive(Clone, Default)]
pub struct CursorToolRuntime {
    next_id: Arc<AtomicU32>,
    execs: Arc<Mutex<HashMap<u32, PendingExec>>>,
    interactions: Arc<Mutex<HashMap<u32, PendingInteraction>>>,
    completed: Arc<Mutex<HashMap<u32, String>>>,
    interrupted: Arc<Mutex<HashSet<u32>>>,
}

pub(crate) struct PendingExec {
    pub call: ToolCall,
    pub context: ExecContext,
    pub started_at_ms: u64,
    pub stdout: String,
    pub stderr: String,
    pub stage: ExecStage,
}

pub(crate) enum ExecStage {
    Direct,
    DynamicMcp(pb::McpToolDefinition),
    EditRead,
    EditWrite(EditWrite),
}

#[derive(Clone, Debug, Default)]
pub struct ExecContext {
    pub conversation_id: String,
    pub root_conversation_id: String,
    pub default_subagent_model: pb::RequestedModel,
    pub subagent_model_overrides: Vec<(SubagentKind, SubagentModelOverride)>,
    pub general_purpose_model_mode: GeneralPurposeModelMode,
    pub terminals_folder: String,
    pub admin_command_denylist: Vec<String>,
    pub mcp_routes: HashMap<(String, String), McpRoute>,
}

#[derive(Clone, Debug)]
pub struct McpRoute {
    pub name: String,
    pub provider_identifier: String,
    pub tool_name: String,
    pub description: String,
}

#[derive(Clone, Debug)]
pub enum SubagentModelOverride {
    Explicit(pb::RequestedModel),
    Inherit,
    Disabled,
}

pub(crate) const TASK_MODEL_VARIANT: &str = "cursor_model_variant";

impl ExecContext {
    fn task_override(&self, name: Option<&str>) -> Option<&SubagentModelOverride> {
        self.subagent_model_overrides
            .iter()
            .find_map(|(kind, selection)| {
                let matches = match kind {
                    SubagentKind::GeneralPurpose => is_general_purpose(name),
                    SubagentKind::Named(kind) => name == Some(kind.as_str()),
                };
                matches.then_some(selection)
            })
    }

    pub fn task_disabled(&self, call: &ToolCall) -> bool {
        call.name.eq_ignore_ascii_case("Task")
            && matches!(
                self.task_override(task_type(call)),
                Some(SubagentModelOverride::Disabled)
            )
    }

    pub(crate) fn task_model(&self, call: &ToolCall) -> pb::RequestedModel {
        let name = task_type(call);
        match self.task_override(name) {
            Some(SubagentModelOverride::Explicit(model)) => return model.clone(),
            Some(SubagentModelOverride::Inherit | SubagentModelOverride::Disabled) => {
                return self.default_subagent_model.clone();
            }
            None => {}
        }
        let requested = call
            .arguments
            .get("model")
            .and_then(serde_json::Value::as_str);
        if let Some(id) = requested.filter(|id| *id != "inherit") {
            return if id == self.default_subagent_model.model_id {
                self.default_subagent_model.clone()
            } else {
                pb::RequestedModel {
                    model_id: id.into(),
                    ..Default::default()
                }
            };
        }
        if self.general_purpose_model_mode == GeneralPurposeModelMode::FollowExplore
            && is_general_purpose(name)
            && !call
                .arguments
                .get("resume")
                .is_some_and(serde_json::Value::is_string)
        {
            if let Some(SubagentModelOverride::Explicit(model)) =
                self.task_override(Some("explore"))
            {
                return model.clone();
            }
        }
        self.default_subagent_model.clone()
    }

    pub fn prepare_call(&self, call: &ToolCall) -> Result<ToolCall> {
        if !call.name.eq_ignore_ascii_case("Task") || self.task_disabled(call) {
            return Ok(call.clone());
        }
        let mut prepared = call.clone();
        let arguments = prepared
            .arguments
            .as_object_mut()
            .ok_or_else(|| Error::Protocol("Task arguments must be a JSON object".into()))?;
        let model = self.task_model(call);
        if model.model_id.is_empty() {
            return Err(Error::Protocol("Task has no model".into()));
        }
        // Keep the original Task model argument for execution. The card needs
        // the resolved variant, but using it as input would change precedence.
        let variant = task_model_variant(&model).unwrap_or(model.model_id);
        arguments.insert(TASK_MODEL_VARIANT.into(), variant.into());
        Ok(prepared)
    }
}

fn task_type(call: &ToolCall) -> Option<&str> {
    call.arguments
        .get("subagent_type")
        .and_then(serde_json::Value::as_str)
}

fn is_general_purpose(name: Option<&str>) -> bool {
    matches!(name, None | Some("" | "generalPurpose"))
}

fn task_model_variant(model: &pb::RequestedModel) -> Option<String> {
    let parameter = |id| {
        model
            .parameters
            .iter()
            .find(|param| param.id == id)
            .map(|param| param.value.as_str())
    };
    let context = parameter("context")?;
    let effort = parameter("reasoning").or_else(|| parameter("effort"));
    let fast = parameter("fast") == Some("true");
    Some(crate::cursor::services::model_catalog::variant_slug(
        &model.model_id,
        context,
        effort,
        fast,
    ))
}

pub(crate) struct PendingInteraction {
    pub call: ToolCall,
    pub started_at_ms: u64,
}

impl CursorToolRuntime {
    pub(crate) fn next_run(&self) -> Self {
        Self {
            next_id: self.next_id.clone(),
            execs: Arc::new(Mutex::new(HashMap::new())),
            interactions: Arc::new(Mutex::new(HashMap::new())),
            completed: Arc::new(Mutex::new(HashMap::new())),
            interrupted: self.interrupted.clone(),
        }
    }

    pub async fn reserve_exec(&self, call: &ToolCall, context: &ExecContext) -> Result<u32> {
        self.reserve_exec_stage(call, context, ExecStage::Direct, None)
            .await
    }

    pub(crate) async fn reserve_dynamic_mcp(
        &self,
        call: &ToolCall,
        context: &ExecContext,
        definition: &pb::McpToolDefinition,
    ) -> Result<u32> {
        self.reserve_exec_stage(
            call,
            context,
            ExecStage::DynamicMcp(definition.clone()),
            None,
        )
        .await
    }

    pub(crate) async fn reserve_edit_read(
        &self,
        call: &ToolCall,
        context: &ExecContext,
    ) -> Result<u32> {
        self.reserve_exec_stage(call, context, ExecStage::EditRead, None)
            .await
    }

    pub(crate) async fn reserve_edit_write(
        &self,
        call: &ToolCall,
        context: &ExecContext,
        write: EditWrite,
        started_at_ms: u64,
    ) -> Result<u32> {
        self.reserve_exec_stage(
            call,
            context,
            ExecStage::EditWrite(write),
            Some(started_at_ms),
        )
        .await
    }

    async fn reserve_exec_stage(
        &self,
        call: &ToolCall,
        context: &ExecContext,
        stage: ExecStage,
        started_at_ms: Option<u64>,
    ) -> Result<u32> {
        let id = self.next_id()?;
        self.execs.lock().await.insert(
            id,
            PendingExec {
                call: call.clone(),
                context: context.clone(),
                started_at_ms: started_at_ms.unwrap_or_else(now_ms),
                stdout: String::new(),
                stderr: String::new(),
                stage,
            },
        );
        Ok(id)
    }

    pub async fn reserve_interaction(&self, call: &ToolCall) -> Result<u32> {
        let id = self.next_id()?;
        self.interactions.lock().await.insert(
            id,
            PendingInteraction {
                call: call.clone(),
                started_at_ms: now_ms(),
            },
        );
        Ok(id)
    }

    pub async fn exec_call(&self, id: u32) -> Option<ToolCall> {
        self.execs
            .lock()
            .await
            .get(&id)
            .map(|entry| entry.call.clone())
    }

    pub async fn append_stdout(&self, id: u32, data: &str) -> bool {
        let mut entries = self.execs.lock().await;
        let Some(entry) = entries.get_mut(&id) else {
            return false;
        };
        entry.stdout.push_str(data);
        true
    }

    pub async fn append_stderr(&self, id: u32, data: &str) -> bool {
        let mut entries = self.execs.lock().await;
        let Some(entry) = entries.get_mut(&id) else {
            return false;
        };
        entry.stderr.push_str(data);
        true
    }

    pub(crate) async fn take_exec(&self, id: u32) -> Option<PendingExec> {
        let pending = self.execs.lock().await.remove(&id);
        if let Some(pending) = &pending {
            self.completed
                .lock()
                .await
                .insert(id, pending.call.call_id.clone());
        }
        pending
    }

    pub(crate) async fn take_interaction(&self, id: u32) -> Option<PendingInteraction> {
        let pending = self.interactions.lock().await.remove(&id);
        if let Some(pending) = &pending {
            self.completed
                .lock()
                .await
                .insert(id, pending.call.call_id.clone());
        }
        pending
    }

    pub async fn completed_call(&self, id: u32) -> Option<String> {
        self.completed.lock().await.get(&id).cloned()
    }

    pub async fn is_interrupted(&self, id: u32) -> bool {
        self.interrupted.lock().await.contains(&id)
    }

    pub async fn clear_completed(&self) {
        self.completed.lock().await.clear();
    }

    pub async fn discard_exec(&self, id: u32) {
        self.execs.lock().await.remove(&id);
    }

    pub async fn discard_interaction(&self, id: u32) {
        self.interactions.lock().await.remove(&id);
    }

    pub async fn drain_running(&self) -> Vec<u32> {
        let mut entries = self.execs.lock().await;
        let mut ids = entries.drain().map(|(id, _)| id).collect::<Vec<_>>();
        ids.sort_unstable();
        self.interactions.lock().await.clear();
        self.completed.lock().await.clear();
        self.interrupted.lock().await.clear();
        ids
    }

    pub async fn interrupt_for_run_replacement(&self) -> Vec<u32> {
        let mut execs = self.execs.lock().await;
        let mut abort_ids = execs.keys().copied().collect::<Vec<_>>();
        let mut interrupted_ids = abort_ids.clone();
        execs.clear();
        drop(execs);

        let mut interactions = self.interactions.lock().await;
        interrupted_ids.extend(interactions.keys().copied());
        interactions.clear();
        drop(interactions);

        self.completed.lock().await.clear();
        self.interrupted.lock().await.extend(interrupted_ids);
        abort_ids.sort_unstable();
        abort_ids
    }

    pub async fn interrupt_for_message(&self) -> Vec<u32> {
        let (abort_ids, interrupted_ids) = {
            let mut entries = self.execs.lock().await;
            let mut abort_ids = Vec::new();
            let mut interrupted_ids = Vec::new();
            entries.retain(|id, entry| {
                interrupted_ids.push(*id);
                let keep_running = entry.call.name.eq_ignore_ascii_case("Task");
                if !keep_running {
                    abort_ids.push(*id);
                }
                keep_running
            });
            (abort_ids, interrupted_ids)
        };
        let interaction_ids = {
            let mut interactions = self.interactions.lock().await;
            let ids = interactions.keys().copied().collect::<Vec<_>>();
            interactions.clear();
            ids
        };
        let mut interrupted = self.interrupted.lock().await;
        interrupted.extend(interrupted_ids);
        interrupted.extend(interaction_ids);
        let mut abort_ids = abort_ids;
        abort_ids.sort_unstable();
        abort_ids
    }

    pub async fn running_exec_ids(&self) -> Vec<u32> {
        let mut ids = self.execs.lock().await.keys().copied().collect::<Vec<_>>();
        ids.sort_unstable();
        ids
    }

    pub async fn running_task_exec_id(&self, call_id: &str) -> Option<u32> {
        self.execs
            .lock()
            .await
            .iter()
            .filter_map(|(id, entry)| {
                (entry.call.call_id == call_id && entry.call.name.eq_ignore_ascii_case("Task"))
                    .then_some(*id)
            })
            .min()
    }

    fn next_id(&self) -> Result<u32> {
        self.next_id
            .fetch_add(1, Ordering::Relaxed)
            .checked_add(1)
            .ok_or_else(|| Error::Protocol("Cursor message id space exhausted".into()))
    }
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
