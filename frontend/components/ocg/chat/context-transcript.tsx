import type { JSX } from "@solidjs/web";
import {
  type Accessor,
  createContext,
  createEffect,
  createMemo,
  createSignal,
  createUniqueId,
  For,
  Show,
  useContext,
} from "solid-js";
import { Button } from "@/components/ui/button";
import { ariaState } from "@/lib/ui-state";
import type { ContextStatus, ConversationTurn } from "../contracts";
import { type I18nKey, useI18n } from "../i18n";
import { useOcgRuntime } from "../runtime/runtime-context";
import { useConversationView } from "./conversation-view";

type SummaryWork = Extract<ContextStatus["work"][number], { kind: "summarization" }>;
type CompactionUse = NonNullable<ConversationTurn["compaction"]>;
type ContextHistoryPage = {
  conversation: string;
  work: SummaryWork[];
  before: string | null;
  error: string | null;
};
const ContextHistory = createContext<{
  result: Accessor<ContextHistoryPage | null>;
  loadMore: () => void;
  onOpenTurn: (turn: string) => void;
}>();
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

const compactionTriggerLabel = {
  manual: "chat.compactionManual",
  rule_based: "chat.compactionRule",
  predictive: "chat.compactionPredictive",
} satisfies Record<SummaryWork["trigger"], I18nKey>;

const stageLabel = {
  direct: "chat.contextStageDirect",
  chunk: "chat.contextStageChunk",
  merge: "chat.contextStageMerge",
} satisfies Record<SummaryWork["stage"], I18nKey>;

export function ContextHistoryProvider(props: {
  conversation?: string;
  onOpenTurn: (turn: string) => void;
  children: JSX.Element;
}) {
  const { api } = useOcgRuntime();
  const [pages, setPages] = createSignal(1);
  const [result, setResult] = createSignal<ContextHistoryPage | null>(null);
  const currentResult = createMemo(() => {
    const page = result();
    return page?.conversation === props.conversation ? page : null;
  });

  createEffect(
    () => [api, props.conversation, pages()] as const,
    ([api, conversation, pages]) => {
      if (!api || !conversation) return;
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
          let nextBefore: string | null = null;
          let firstWorkPage: number | null = null;
          for (let page = 0; ; page++) {
            const status = await api.readContextStatus(conversation, {
              before,
              limit: 50,
              signal: abort.signal,
            });
            work.push(...status.work);
            if (firstWorkPage === null && work.length > 0) firstWorkPage = page;
            nextBefore = status.next_before;
            if (!nextBefore) break;
            if (nextBefore === before) throw new Error("Context cursor did not advance.");
            if (firstWorkPage !== null && page >= firstWorkPage + pages - 1) break;
            before = nextBefore;
          }
          if (!abort.signal.aborted)
            setResult({ conversation, work, before: nextBefore, error: null });
        } catch (error) {
          if (!abort.signal.aborted)
            setResult({
              conversation,
              work: currentResult()?.work ?? [],
              before: currentResult()?.before ?? null,
              error: error instanceof Error ? error.message : String(error),
            });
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

  return (
    <ContextHistory
      value={{
        result: currentResult,
        loadMore: () => setPages((count) => count + 1),
        onOpenTurn: (turn) => props.onOpenTurn(turn),
      }}
    >
      {props.children}
    </ContextHistory>
  );
}

export function ContextTranscript() {
  const history = useContext(ContextHistory);
  const view = useConversationView();
  const i18n = useI18n();
  const inlineArtifacts = createMemo(
    () => new Set(view.messages().flatMap((message) => message.compaction?.artifact ?? [])),
  );
  const work = createMemo(() =>
    history?.result()?.work.filter((item) => !inlineArtifacts().has(item.job)),
  );
  return (
    <Show when={work()?.length || history?.result()?.error || history?.result()?.before}>
      <section class="my-4 space-y-3 text-sm" aria-label={i18n.t("chat.contextHistory")}>
        <h2 class="text-sm font-semibold">{i18n.t("chat.contextHistory")}</h2>
        <Show when={history?.result()?.error}>
          {(error) => (
            <p role="status" class="text-destructive">
              {error()}
            </p>
          )}
        </Show>
        <ol class="space-y-4">
          <For each={work()} keyed={(work) => work.job}>
            {(work) => <ContextWork work={work()} onOpenTurn={history?.onOpenTurn} />}
          </For>
        </ol>
        <Show when={history?.result()?.before}>
          <Button variant="ghost" size="sm" onClick={history?.loadMore}>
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
            <For each={props.work.chunks} keyed={(chunk) => chunk.job}>
              {(chunk, index) => {
                const key = () => states[chunk().state as keyof typeof states];
                return (
                  <li>
                    {t("chat.contextChunkState", {
                      number: index() + 1,
                      state:
                        chunk().state === "completed"
                          ? t("chat.contextChunkCompleted")
                          : key()
                            ? t(key()!)
                            : chunk().state,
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

function ContextWork(props: { work: SummaryWork; onOpenTurn?: (turn: string) => void }) {
  return (
    <li class="space-y-1 text-xs text-muted-foreground">
      <ContextWorkProgress work={props.work} />
      <Show when={props.work.last_adoption}>
        {(adoption) => (
          <AdoptionDetails
            at={adoption().at_us}
            turn={adoption().turn}
            onOpenTurn={props.onOpenTurn}
          />
        )}
      </Show>
      {hasCompactionSummary(props.work.state) && <ContextSummary job={props.work.job} />}
    </li>
  );
}

function AdoptionDetails(props: {
  at: number;
  turn?: string;
  onOpenTurn?: (turn: string) => void;
}) {
  const i18n = useI18n();
  return (
    <div class="flex flex-wrap items-center gap-x-2">
      <span>
        {i18n.t("chat.contextAdoptedAt", {
          time: new Intl.DateTimeFormat(i18n.locale, {
            dateStyle: "medium",
            timeStyle: "short",
          }).format(props.at / 1000),
        })}
      </span>
      <Show when={props.onOpenTurn && props.turn}>
        {(turn) => (
          <button
            type="button"
            class="text-foreground underline underline-offset-2"
            onClick={() => props.onOpenTurn?.(turn())}
          >
            {i18n.t("chat.contextOpenAdoptingTurn")}
          </button>
        )}
      </Show>
    </div>
  );
}

export function ContextCompacted(props: {
  compaction: CompactionUse;
  messageId: string;
  turn?: string;
}) {
  const { t } = useI18n();
  const [summary, setSummary] = createSignal(false);
  const [details, setDetails] = createSignal(false);
  const summaryId = createUniqueId();
  const detailsId = createUniqueId();
  const triggerClass =
    "group inline-flex cursor-pointer items-center gap-1 rounded hover:text-foreground focus-visible:outline-2 focus-visible:outline-ring";

  return (
    <div
      data-slot="context-compacted"
      data-message-id={props.messageId}
      data-turn-id={props.turn}
      tabindex={-1}
      class="my-4 space-y-1 px-2 text-xs text-muted-foreground"
    >
      <div class="flex items-center gap-3" role="status">
        <span class="h-px flex-1 bg-border" />
        <span>{t("chat.compacted")}</span>
        <span class="h-px flex-1 bg-border" />
      </div>
      <div class="flex flex-wrap gap-x-3 gap-y-1">
        <button
          type="button"
          class={triggerClass}
          aria-controls={summaryId}
          aria-expanded={ariaState(summary())}
          onClick={() => setSummary((open) => !open)}
        >
          <span aria-hidden="true" class="group-aria-expanded:rotate-90">
            ▸
          </span>
          {t("chat.contextSummary")}
        </button>
        <button
          type="button"
          class={triggerClass}
          aria-controls={detailsId}
          aria-expanded={ariaState(details())}
          onClick={() => setDetails((open) => !open)}
        >
          <span aria-hidden="true" class="group-aria-expanded:rotate-90">
            ▸
          </span>
          {t("chat.contextDetails")}
        </button>
      </div>
      <div id={summaryId} hidden={!summary()}>
        <Show when={summary()}>
          <ContextSummaryContent job={props.compaction.artifact} />
        </Show>
      </div>
      <div id={detailsId} hidden={!details()} class="space-y-1">
        <Show when={details()}>
          <CompactionDetails compaction={props.compaction} turn={props.turn} />
        </Show>
      </div>
    </div>
  );
}

function CompactionDetails(props: { compaction: CompactionUse; turn?: string }) {
  const { api } = useOcgRuntime();
  const { t } = useI18n();
  const history = useContext(ContextHistory);
  const recent = createMemo(() =>
    history?.result()?.work.find((item) => item.job === props.compaction.artifact),
  );
  const [older, setOlder] = createSignal<SummaryWork>();
  const [error, setError] = createSignal<string>();
  const work = createMemo(
    () => recent() ?? (older()?.job === props.compaction.artifact ? older() : undefined),
  );
  const adoption = () => work()?.last_adoption;

  createEffect(
    () =>
      [
        history?.result()?.conversation,
        recent() ? null : history?.result()?.before,
        props.compaction.artifact,
      ] as const,
    ([conversation, before, artifact]) => {
      if (!api || !conversation || !before) return;
      const abort = new AbortController();
      setError(undefined);
      const read = async () => {
        try {
          let cursor: string | null = before;
          while (cursor) {
            const status = await api.readContextStatus(conversation, {
              before: cursor,
              signal: abort.signal,
            });
            if (abort.signal.aborted) return;
            const match = status.work.find((item) => item.job === artifact);
            if (match) {
              setOlder(match);
              return;
            }
            if (status.next_before === cursor) throw new Error("Context cursor did not advance.");
            cursor = status.next_before;
          }
        } catch (cause) {
          if (!abort.signal.aborted)
            setError(cause instanceof Error ? cause.message : String(cause));
        }
      };
      void read();
      return () => abort.abort();
    },
  );

  return (
    <>
      <Show
        when={work()}
        fallback={
          <p class="font-medium text-foreground">
            {t("chat.contextWorkReason", {
              reason: t(compactionTriggerLabel[props.compaction.kind]),
            })}
          </p>
        }
      >
        {(work) => <ContextWorkProgress work={work()} />}
      </Show>
      <AdoptionDetails
        at={adoption()?.at_us ?? props.compaction.at_us}
        turn={adoption()?.turn === props.turn ? undefined : adoption()?.turn}
        onOpenTurn={history?.onOpenTurn}
      />
      <Show when={error()}>
        {(message) => (
          <p role="status" class="text-destructive">
            {message()}
          </p>
        )}
      </Show>
    </>
  );
}

export function ContextSummary(props: { job: string }) {
  const { t } = useI18n();
  const [open, setOpen] = createSignal(false);
  return (
    <details class="mt-1 text-xs" onToggle={(event) => setOpen(event.currentTarget.open)}>
      <summary class="cursor-pointer">{t("chat.contextSummary")}</summary>
      <Show when={open()}>
        <ContextSummaryContent job={props.job} />
      </Show>
    </details>
  );
}

function ContextSummaryContent(props: { job: string }) {
  const { api } = useOcgRuntime();
  const i18n = useI18n();
  const [result, setResult] = createSignal<
    { summary: string; omissions: string[] | null } | string | null
  >(null);

  createEffect(
    () => [api, props.job, i18n.t],
    () => {
      if (!api) return;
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

  const content = createMemo(() => {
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
  });
  return <div>{content()}</div>;
}
