import { Shield, ShieldOff } from "@lucide/solid";
import { createEffect, createMemo, createSignal, createUniqueId, Show } from "solid-js";
import { type Project, projectDecisionThresholdPercent } from "../../contracts";
import { useI18n } from "../../i18n";
import { useOcgRuntime } from "../../runtime/runtime-context";
import { ghostButton } from "../ui/surfaces";

import { DecisionAgentSelect } from "./decision-agent-select";

type DecisionEdit = { threshold: number } | { agent: string | null };

const triggerClass = `${ghostButton} size-8 shrink-0 disabled:opacity-40`;

export function ComposerDecisionShield(props: { projectId?: string | null }) {
  const { t } = useI18n();
  return (
    <Show
      when={props.projectId}
      keyed
      fallback={
        <button
          type="button"
          class={triggerClass}
          disabled
          aria-label={t("chat.composer.selectDecisionProject")}
          title={t("chat.composer.selectDecisionProject")}
        >
          <Shield class="size-4" aria-hidden="true" />
        </button>
      }
    >
      {(id) => <ProjectDecisionSlider projectId={id} />}
    </Show>
  );
}

function ProjectDecisionSlider(props: { projectId: string }) {
  const { api } = useOcgRuntime();
  const { t } = useI18n();
  const id = createUniqueId();
  const [project, setProject] = createSignal<Project>();
  const [preview, setPreview] = createSignal<number>();
  const [agentPreview, setAgentPreview] = createSignal<string | null>();
  const [open, setOpen] = createSignal(false);
  let saving = false;
  const [error, setError] = createSignal("");
  let trigger: HTMLButtonElement | undefined;
  const receive = (next: Project | undefined) =>
    setProject((current) =>
      current && next && current.updated_at_us > next.updated_at_us ? current : next,
    );
  createEffect(
    () => props.projectId,
    (projectId) =>
      api.subscribeProjects(
        (page) => receive(page.projects.find((item) => item.id === projectId)),
        (cause) => setError(cause instanceof Error ? cause.message : String(cause)),
      ),
  );
  const saved = createMemo(() => projectDecisionThresholdPercent(project()?.decision));
  const agent = createMemo(() => {
    const requested = agentPreview();
    return requested === undefined ? (project()?.decision?.decision_profile ?? null) : requested;
  });
  const percent = createMemo(() => preview() ?? saved());
  const valueLabel = createMemo(() => {
    if (percent() === 0) return t("chat.composer.decisionsUnattended");
    if (percent() === 100) return t("chat.composer.decisionsOff");
    return `${percent()}%`;
  });
  const label = createMemo(() => t("chat.composer.approvalThreshold"));
  const pending = new Map<"threshold" | "agent", DecisionEdit>();

  async function save(edit: DecisionEdit) {
    if ("threshold" in edit) {
      setPreview(edit.threshold);
      pending.set("threshold", edit);
    } else {
      setAgentPreview(edit.agent);
      pending.set("agent", edit);
    }
    setError("");
    if (saving) return;
    saving = true;
    try {
      for (const [field, next] of pending) {
        pending.delete(field);
        try {
          const change =
            "threshold" in next
              ? { minimum_confidence: next.threshold / 100 }
              : { decision_profile: next.agent };
          receive(await api.configureProjectDecision(props.projectId, change));
        } catch (cause) {
          setError(cause instanceof Error ? cause.message : String(cause));
        }
        if ("threshold" in next) {
          setPreview((current) => (current === next.threshold ? undefined : current));
        } else if (!pending.has("agent")) {
          setAgentPreview(undefined);
        }
      }
    } finally {
      saving = false;
    }
  }

  return (
    <>
      <button
        type="button"
        ref={(element) => {
          trigger = element;
        }}
        popovertarget={id}
        class={triggerClass}
        aria-label={project() ? `${label()} · ${valueLabel()}` : label()}
        title={project() ? `${label()} · ${valueLabel()}` : label()}
      >
        {project() && saved() === 100 ? (
          <ShieldOff class="size-4" aria-hidden="true" />
        ) : (
          <Shield class="size-4" aria-hidden="true" />
        )}
      </button>
      <div
        id={id}
        popover="auto"
        role="group"
        aria-label={label()}
        class="fixed inset-auto m-0 w-24 flex-col items-center overflow-x-hidden rounded-xl border border-border bg-popover px-2 py-3 text-center text-popover-foreground shadow-lg open:flex"
        onBeforeToggle={(event) => {
          setOpen(event.newState === "open");
          if (event.newState !== "open") {
            if (!saving) setPreview(undefined);
            return;
          }
          if (!trigger) return;
          const rect = trigger.getBoundingClientRect();
          const width = Number.parseFloat(getComputedStyle(event.currentTarget).width);
          const left = rect.left + (rect.width - width) / 2;
          event.currentTarget.style.left = `${Math.max(8, Math.min(left, window.innerWidth - width - 8))}px`;
          event.currentTarget.style.bottom = `${window.innerHeight - rect.top + 6}px`;
        }}
      >
        <label for={id + "-slider"} class="block text-xs font-medium">
          {label()}
        </label>
        <Show
          when={project()}
          fallback={!error() && <p class="mt-2 text-xs">{t("common.loading")}</p>}
        >
          <span
            class={`mt-1 max-w-full text-balance font-semibold tabular-nums [word-break:keep-all] ${percent() === 0 || percent() === 100 ? "text-xs" : "text-sm"}`}
          >
            {valueLabel()}
          </span>
          <input
            id={id + "-slider"}
            type="range"
            min="0"
            max="100"
            step="0.1"
            aria-orientation="vertical"
            aria-valuetext={valueLabel()}
            class="mt-3 h-28 w-6 cursor-pointer accent-primary [writing-mode:vertical-lr] [direction:rtl]"
            value={percent()}
            onInput={(event) => setPreview(event.currentTarget.valueAsNumber)}
            onChange={(event) => void save({ threshold: event.currentTarget.valueAsNumber })}
          />
          <Show when={open()}>
            <DecisionAgentSelect value={agent()} onChange={(agent) => void save({ agent })} />
          </Show>
        </Show>
        {error() && (
          <p role="alert" class="mt-2 max-w-full wrap-anywhere text-xs text-destructive">
            {error()}
          </p>
        )}
      </div>
    </>
  );
}
