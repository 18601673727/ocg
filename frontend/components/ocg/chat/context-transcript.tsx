import { createEffect, createMemo, createSignal, For, Show } from "solid-js";
import { Button } from "@/components/ui/button";
import type { ContextStatus } from "../contracts";
import { type I18nKey, useI18n } from "../i18n";
import { useOcgRuntime } from "../runtime/runtime-context";

type SummaryWork = Extract<ContextStatus["work"][number], { kind: "summarization" }>;
const states = {
  queued: "chat.contextStateQueued",
  preparing: "chat.contextStatePreparing",
  completed: "chat.contextStatePrepared",
  prepared: "chat.contextStatePrepared",
  adopted: "chat.contextStateAdopted",
  part_ready: "chat.contextStatePartReady",
  failed: "chat.contextStateFailed",
  cancelled: "chat.contextStateCancelled",
  unknown: "chat.contextStateUnknown",
  discarded: "chat.contextStateDiscarded",
  stale: "chat.contextStateIncompatible",
  incompatible: "chat.contextStateIncompatible",
  unverified: "chat.contextStateUnverified",
} as const;

export const compactionTriggerLabel = {
  manual: "chat.compactionManual",
  rule_based: "chat.compactionRule",
  predictive: "chat.compactionPredictive",
} satisfies Record<SummaryWork["trigger"], I18nKey>;

const stageLabel = {
  direct: "chat.contextStageDirect",
  chunk: "chat.contextStageChunk",
  merge: "chat.contextStageMerge",
} satisfies Record<SummaryWork["stage"], I18nKey>;

export function ContextTranscript(props: {
  conversation?: string;
  onOpenTurn: (turn: string) => void;
}) {
  const { api } = useOcgRuntime();
  const i18n = useI18n();
  const [pages, setPages] = createSignal(1);
  const [result, setResult] = createSignal<{
    work: SummaryWork[];
    more: boolean;
    error: string | null;
  } | null>(null);
  const workByJob = createMemo(() => new Map(result()?.work.map((work) => [work.job, work])));

  createEffect(
    () => [api, props.conversation, pages()],
    () => {
      if (!api || !props.conversation) return;
      const abort = new AbortController();
      let running = false;
      let again = false;
      const refresh = async () => {
        if (running) {
          again = true;
          return;
        }
        running = true;
        try {
          let before: string | undefined;
          const work: SummaryWork[] = [];
          let more = false;
          let firstWorkPage: number | null = null;
          for (let page = 0; ; page++) {
            const status = await api.readContextStatus(props.conversation!, {
              before,
              limit: 50,
              signal: abort.signal,
            });
            work.push(
              ...status.work.filter((item): item is SummaryWork => item.kind === "summarization"),
            );
            if (firstWorkPage === null && work.length > 0) firstWorkPage = page;
            more = status.next_before !== null;
            if (!status.next_before) break;
            if (status.next_before === before) throw new Error("Context cursor did not advance.");
            if (firstWorkPage !== null && page >= firstWorkPage + pages() - 1) break;
            before = status.next_before;
          }
          if (!abort.signal.aborted) setResult({ work, more, error: null });
        } catch (error) {
          if (!abort.signal.aborted)
            setResult((current) => ({
              work: current?.work ?? [],
              more: current?.more ?? false,
              error: error instanceof Error ? error.message : String(error),
            }));
        } finally {
          running = false;
          if (again && !abort.signal.aborted) {
            again = false;
            void refresh();
          }
        }
      };
      const unsubscribe = api.subscribeCatalog(
        () => void refresh(),
        () => void refresh(),
      );
      void refresh();
      return () => {
        abort.abort();
        unsubscribe();
      };
    },
  );

  const visible = createMemo(() =>
    Boolean(props.conversation && api && (workByJob().size > 0 || result()?.error)),
  );
  return (
    <Show when={visible()}>
      <section class="my-4 space-y-3 text-sm" aria-label={i18n.t("chat.contextHistory")}>
        <h2 class="text-sm font-semibold">{i18n.t("chat.contextHistory")}</h2>
        <Show when={result()?.error}>
          {(error) => (
            <p role="status" class="text-destructive">
              {error()}
            </p>
          )}
        </Show>
        <ol class="space-y-4">
          <For each={[...workByJob().keys()]}>
            {(job) => <ContextWork work={workByJob().get(job)!} onOpenTurn={props.onOpenTurn} />}
          </For>
        </ol>
        <Show when={result()?.more}>
          <Button variant="ghost" size="sm" onClick={() => setPages((count) => count + 1)}>
            {i18n.t("chat.contextHistoryMore")}
          </Button>
        </Show>
      </section>
    </Show>
  );
}

export function ContextWorkProgress(props: { work: SummaryWork }) {
  const { t } = useI18n();
  const stateKey = createMemo(() => states[props.work.state as keyof typeof states]);
  const completedChunks = createMemo(
    () => props.work.chunks.filter((chunk) => chunk.state === "completed").length,
  );

  return (
    <>
      <p class="font-medium text-foreground">
        {t("chat.contextWorkReason", { reason: t(compactionTriggerLabel[props.work.trigger]) })}
      </p>
      <p>
        {t(stageLabel[props.work.stage])} ·{" "}
        {t("chat.contextWorkState", { state: stateKey() ? t(stateKey()) : props.work.state })} ·{" "}
        {t("context.sourceRange", { count: props.work.source.turn_count })}
      </p>
      <Show when={props.work.last_adoption?.check} keyed>
        {(check) => (
          <p>
            {t("chat.contextAdoptionCheck", {
              method: t(
                check.method === "provider_count"
                  ? "chat.contextProviderCount"
                  : "chat.contextLocalEstimate",
              ),
              before: check.before_tokens,
              after: check.after_tokens,
              target: check.target_tokens,
              minimum: check.minimum_savings_tokens,
            })}
          </p>
        )}
      </Show>
      {props.work.chunks.length > 0 && (
        <details class="mt-1">
          <summary class="cursor-pointer">
            {t("chat.contextChunkProgress", {
              completed: completedChunks(),
              total: props.work.chunks.length,
            })}
          </summary>
          <ol class="mt-1 space-y-0.5 pl-4">
            <For each={props.work.chunks}>
              {(chunk, index) => {
                const key = states[chunk.state as keyof typeof states];
                return (
                  <li>
                    {t("chat.contextChunkState", {
                      number: index() + 1,
                      state:
                        chunk.state === "completed"
                          ? t("chat.contextChunkCompleted")
                          : key
                            ? t(key)
                            : chunk.state,
                    })}
                  </li>
                );
              }}
            </For>
          </ol>
        </details>
      )}
      <Show when={props.work.last_rejection} keyed>
        {(rejection) => (
          <p class="mt-1">
            {t("chat.contextAdoptionRejected", {
              reason: t(
                (
                  {
                    above_target: "chat.contextAboveTarget",
                    insufficient_savings: "chat.contextInsufficientSavings",
                    policy_unavailable: "chat.contextAdoptionPolicyUnavailable",
                  } as const
                )[rejection.reason],
                {
                  method: t(
                    rejection.method === "provider_count"
                      ? "chat.contextProviderCount"
                      : "chat.contextLocalEstimate",
                  ),
                  before: rejection.before_tokens,
                  after: rejection.after_tokens,
                  target: rejection.target_tokens ?? "",
                  savings: rejection.before_tokens - rejection.after_tokens,
                  minimum: rejection.minimum_savings_tokens ?? "",
                },
              ),
            })}
          </p>
        )}
      </Show>
      {props.work.failure && <p class="mt-1 text-destructive">{props.work.failure}</p>}
    </>
  );
}

export function hasCompactionSummary(state: string) {
  return [
    "completed",
    "prepared",
    "adopted",
    "part_ready",
    "discarded",
    "stale",
    "incompatible",
    "unverified",
  ].includes(state);
}

function ContextWork(props: { work: SummaryWork; onOpenTurn: (turn: string) => void }) {
  const i18n = useI18n();

  return (
    <li class="space-y-1 text-xs text-muted-foreground">
      <ContextWorkProgress work={props.work} />
      {props.work.last_adoption && (
        <div class="flex flex-wrap items-center gap-x-2">
          <span>
            {i18n.t("chat.contextAdoptedAt", {
              time: new Intl.DateTimeFormat(i18n.locale, {
                dateStyle: "medium",
                timeStyle: "short",
              }).format(props.work.last_adoption.at_us / 1000),
            })}
          </span>
          <button
            type="button"
            class="text-foreground underline underline-offset-2"
            onClick={() => {
              const turn = props.work.last_adoption?.turn;
              if (turn) props.onOpenTurn(turn);
            }}
          >
            {i18n.t("chat.contextOpenAdoptingTurn")}
          </button>
        </div>
      )}
      {hasCompactionSummary(props.work.state) && <ContextSummary job={props.work.job} />}
    </li>
  );
}

export function ContextSummary(props: { job: string }) {
  const { api } = useOcgRuntime();
  const i18n = useI18n();
  const [open, setOpen] = createSignal(false);
  const [result, setResult] = createSignal<
    { summary: string; omissions: string[] | null } | string | null
  >(null);

  createEffect(
    () => [open(), api, props.job, i18n.t],
    () => {
      if (!open() || !api) return;
      const abort = new AbortController();
      setResult(null);
      void api.readLatestOutput(props.job, abort.signal).then(
        (output) => {
          if (abort.signal.aborted) return;
          const value = output?.value;
          const details = value && typeof value === "object" ? value : null;
          const summary =
            output?.summary ??
            (details && "summary" in details && typeof details.summary === "string"
              ? details.summary
              : null);
          const omissions =
            details && "omitted_details" in details && Array.isArray(details.omitted_details)
              ? details.omitted_details.filter((item): item is string => typeof item === "string")
              : null;
          setResult(summary ? { summary, omissions } : i18n.t("chat.contextSummaryUnavailable"));
        },
        (error: unknown) => {
          if (!abort.signal.aborted)
            setResult(error instanceof Error ? error.message : String(error));
        },
      );
      return () => abort.abort();
    },
  );

  return (
    <details class="mt-1 text-xs" onToggle={(event) => setOpen(event.currentTarget.open)}>
      <summary class="cursor-pointer">{i18n.t("chat.contextSummary")}</summary>
      {(() => {
        const value = result();
        if (value === null) return <p>{i18n.t("common.loading")}</p>;
        if (typeof value === "string") return <p>{value}</p>;
        return (
          <div class="mt-2 space-y-2 whitespace-pre-wrap break-words">
            <p>{value.summary}</p>
            <p class="text-muted-foreground">{i18n.t("chat.contextOmissionEvidence")}</p>
            {value.omissions &&
              (value.omissions.length > 0 ? (
                <div>
                  <p class="font-medium">{i18n.t("chat.contextOmissions")}</p>
                  <ul class="list-disc space-y-1 pl-4">
                    <For each={value.omissions}>{(omission) => <li>{omission}</li>}</For>
                  </ul>
                </div>
              ) : (
                <p>{i18n.t("chat.contextNoOmissions")}</p>
              ))}
          </div>
        );
      })()}
    </details>
  );
}
