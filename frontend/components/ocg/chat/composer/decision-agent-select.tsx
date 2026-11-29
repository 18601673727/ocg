import { createEffect, createMemo, createSignal } from "solid-js";
import { Select, SelectItem } from "@/components/ui/select";
import { type ProfilesSnapshot, projectDecisionAgents } from "../../contracts";
import { useI18n } from "../../i18n";
import { useOcgRuntime } from "../../runtime/runtime-context";

export function DecisionAgentSelect(props: {
  value: string | null;
  onChange(value: string | null): void;
}) {
  const { t } = useI18n();
  const { api } = useOcgRuntime();
  const [profiles, setProfiles] = createSignal<ProfilesSnapshot | null>(null);
  const [error, setError] = createSignal("");
  const [attempt, setAttempt] = createSignal(0);
  const reload = () => setAttempt((value) => value + 1);
  createEffect(
    () => api,
    (client) => client.onProfilesChanged(reload),
  );
  createEffect(
    () => attempt(),
    () => {
      const controller = new AbortController();
      setError("");
      void api
        .readProfiles(controller.signal)
        .then((result) => {
          if (!controller.signal.aborted) setProfiles(result);
        })
        .catch((cause) => {
          if (!controller.signal.aborted)
            setError(cause instanceof Error ? cause.message : String(cause));
        });
      return () => controller.abort();
    },
  );

  const options = createMemo(() => {
    const catalog = profiles();
    if (!catalog) return [{ value: props.value ?? "", label: t("common.loading") }];
    const agents = projectDecisionAgents(catalog);
    const items = [
      { value: "", label: t("chat.composer.defaultDecisionAgent") },
      ...agents.map(({ id, name }) => ({ value: id, label: name })),
    ];
    // Project settings also support assigning a model directly.
    if (props.value && !agents.some(({ id }) => id === props.value)) {
      const model = [...catalog.llm_profiles, ...catalog.decision_profiles].find(
        ({ id }) => id === props.value,
      );
      items.push({ value: props.value, label: model?.name || model?.model || props.value });
    }
    return items;
  });

  return (
    <div class="mt-3 grid w-full min-w-0 gap-1 border-t border-border pt-2">
      <label class="grid min-w-0 gap-1 text-xs font-medium">
        {t("chat.composer.decisionAgent")}
        <Select
          size="sm"
          class="w-full max-w-full min-w-0 gap-1 px-1.5 text-xs"
          value={props.value ?? ""}
          items={options()}
          disabled={!profiles()}
          title={
            props.value
              ? options().find(({ value }) => value === props.value)?.label
              : t("commands.default")
          }
          onValueChange={(next) => {
            if (next !== null && (next || null) !== props.value) props.onChange(next || null);
          }}
        >
          {options().map((item) => (
            <SelectItem value={item.value}>{item.label}</SelectItem>
          ))}
        </Select>
      </label>
      {error() && (
        <p role="alert" class="wrap-anywhere text-xs text-destructive">
          {error()}{" "}
          <button type="button" class="underline" onClick={reload}>
            {t("common.retry")}
          </button>
        </p>
      )}
    </div>
  );
}
