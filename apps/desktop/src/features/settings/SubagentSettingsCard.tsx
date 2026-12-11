import { useEffect, useState } from "react";
import { api, type GeneralPurposeModelMode } from "../../shared/api";
import { useMessage } from "../../shared/ui/message";
import { Select } from "../../shared/ui/Select";
import { TitledCard } from "../../shared/ui/TitledCard";
import styles from "./SettingsPage.module.scss";

export function SubagentSettingsCard() {
  const message = useMessage();
  const [mode, setMode] = useState<GeneralPurposeModelMode | null>(null);
  const [saving, setSaving] = useState(false);

  useEffect(() => {
    let active = true;
    void api.generalPurposeModelMode().then((saved) => {
      if (active) setMode(saved);
    }).catch((cause: unknown) => {
      if (active) message(cause instanceof Error ? cause.message : String(cause));
    });
    return () => { active = false; };
  }, [message]);

  const save = async (next: string) => {
    if (next === mode || (next !== "inherit" && next !== "follow_explore")) return;
    setSaving(true);
    try {
      setMode(await api.setGeneralPurposeModelMode(next));
    } catch (cause) {
      message(cause instanceof Error ? cause.message : String(cause));
    } finally {
      setSaving(false);
    }
  };

  return <TitledCard title={t("子代理设置")}>
    <div className={styles.settingRow}>
      <div>
        <strong>{t("通用子代理模型")}</strong>
        <small>{t("跟随 Explore 时，新启动的通用子代理使用 Explore 显式选择的模型和档位。Explore 未指定模型时继承主会话。")}</small>
      </div>
      <div className={styles.languageControl}>
        <Select
          value={mode ?? t("加载中…")}
          disabled={mode === null || saving}
          ariaLabel={t("通用子代理模型")}
          options={[
            { value: "inherit", label: t("继承主会话") },
            { value: "follow_explore", label: t("跟随 Explore") },
          ]}
          onChange={(next) => void save(next)}
        />
      </div>
    </div>
  </TitledCard>;
}
