import { Input } from "@/components/ui/input";
import { type ElementProps, splitProps, type View } from "@/lib/ui-state";
import { cn } from "@/lib/utils";
import type { LlmProfile } from "../contracts";
import type { I18nKey, TranslateFn } from "../i18n";
import { ApiError } from "../runtime/api-client";

export function ApiKeyInput(viewProps: Omit<ElementProps<"input">, "type">) {
  const [, props] = splitProps(viewProps, ["class"]);

  return (
    <Input
      {...props}
      type="text"
      class={cn("[&:not(:placeholder-shown)]:[-webkit-text-security:disc]", viewProps.class)}
      autocomplete="off"
      autocapitalize="none"
      autocorrect="off"
      spellcheck="false"
    />
  );
}

export function Section(props: {
  id: string;
  title: string;
  description: string;
  action?: View;
  children: View;
}) {
  return (
    <section aria-labelledby={props.id} class="rounded-xl border border-border bg-card p-4 sm:p-6">
      <div class="flex flex-wrap items-start justify-between gap-3 border-b border-border pb-4">
        <div class="min-w-0 flex-[1_1_15rem]">
          <h2 id={props.id} class="text-lg font-semibold tracking-tight">
            {props.title}
          </h2>
          <p class="mt-1 max-w-prose text-sm leading-6 text-muted-foreground">
            {props.description}
          </p>
        </div>
        {props.action}
      </div>
      <div class="space-y-4 pt-4">{props.children}</div>
    </section>
  );
}

export function describeError(error: unknown, t: TranslateFn): string {
  if (error instanceof ApiError) {
    if (error.code === "executor_unavailable") return t("settings.error.executorUnavailable");
    return error.detail
      ? `${error.detail} (${error.code})`
      : t("settings.error.refused", { code: error.code, status: error.status });
  }
  return error instanceof Error ? error.message : t("settings.error.incomplete");
}

export function describeProviderError(error: unknown, t: TranslateFn): string {
  if (!(error instanceof ApiError)) return t("settings.error.incomplete");
  if (error.code === "provider_rejected") {
    const reason = error.provider?.reason;
    const status = error.provider?.status;
    if (reason === "credential_expired") return t("settings.llm.providerError.expired");
    if (reason === "unauthorized" || status === 401)
      return t("settings.llm.providerError.unauthorized");
    if (reason === "forbidden" || status === 403) return t("settings.llm.providerError.forbidden");
    if (reason === "quota_exceeded" || status === 402) return t("settings.llm.providerError.quota");
    if (reason === "rate_limited" || status === 429) return t("settings.llm.providerError.rate");
    if (reason === "unavailable" || (status !== undefined && status >= 500)) {
      return t("settings.llm.providerError.unavailable");
    }
    return status === undefined
      ? t("settings.llm.providerError.rejected")
      : t("settings.llm.providerError.status", { status });
  }
  const messages: Partial<Record<string, I18nKey>> = {
    provider_unreachable: "settings.llm.providerError.unreachable",
    models_not_listed: "settings.llm.providerError.notListed",
    invalid_endpoint: "settings.llm.providerError.endpoint",
    invalid_credential: "settings.llm.providerError.invalidCredential",
    invalid_credential_ref: "settings.llm.providerError.credentialRef",
    credential_origin_mismatch: "settings.llm.providerError.credentialOrigin",
    invalid_headers: "settings.llm.providerError.headers",
    invalid_body: "settings.llm.providerError.invalidRequest",
    profile_changed: "settings.llm.providerError.changed",
    profile_revision_changed: "settings.llm.providerError.changed",
    profile_not_found: "settings.llm.providerError.notFound",
    connection_lost: "settings.llm.providerError.connectionLost",
    executor_unavailable: "settings.error.executorUnavailable",
  };
  const key = messages[error.code];
  return key ? t(key) : t("settings.error.refused", { code: error.code, status: error.status });
}

export function refusalText(
  t: TranslateFn,
  error: unknown,
  known: Partial<Record<string, I18nKey>>,
): string {
  if (error instanceof ApiError && error.code in known) {
    const key = known[error.code];
    if (key) {
      return t(key, { detail: error.detail });
    }
  }
  return describeError(error, t);
}

export function selectableLlmProfiles(
  profiles: readonly LlmProfile[],
  ...selected: (string | null | undefined)[]
): LlmProfile[] {
  return profiles.filter((profile) => profile.enabled || selected.includes(profile.id));
}
