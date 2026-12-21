import { createEffect, createSignal, onCleanup } from "solid-js";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Select, SelectItem } from "@/components/ui/select";
import { ariaState } from "@/lib/ui-state";
import { cn } from "@/lib/utils";
import type { ProxySettings, ProxySettingsInput, ProxyTestResult } from "../contracts/api";
import { useI18n } from "../i18n";
import { SELECTED_OPTION } from "../primitives/selection";
import { type ApiClient, ApiError } from "../runtime/api-client";
import { describeError, refusalText, Section } from "./settings-parts";

export function ProxySection(props: { client: ApiClient }) {
  const i18n = useI18n();
  const [mode, setMode] = createSignal<ProxySettings["mode"]>();
  const [protocol, setProtocol] = createSignal("http");
  const [address, setAddress] = createSignal("");
  const [auth, setAuth] = createSignal(false);
  const [username, setUsername] = createSignal("");
  const [password, setPassword] = createSignal("");
  const [stored, setStored] = createSignal<ProxySettings>();
  const [error, setError] = createSignal<string>();
  const [invalidUrl, setInvalidUrl] = createSignal(false);
  const [pending, setPending] = createSignal<"test" | "save">();
  const [testResult, setTestResult] = createSignal<ProxyTestResult>();
  const [saved, setSaved] = createSignal(false);
  const testController = new AbortController();
  onCleanup(() => testController.abort());

  const url = () => `${protocol()}://${address().trim()}`;
  const canKeepPassword = () => {
    const previous = stored();
    return (
      previous?.mode === "custom" && previous.url === url() && previous.username === username()
    );
  };

  function updateAddress(value: string) {
    const full = /^(http|socks5h?):\/\/(.*)$/i.exec(value.trim());
    if (full) setProtocol(full[1].toLowerCase());
    setAddress(full ? full[2] : value);
  }

  function apply(settings: ProxySettings) {
    setStored(settings);
    setMode(settings.mode);
    updateAddress(settings.mode === "custom" ? settings.url : "http://");
    const user = settings.mode === "custom" ? settings.username : undefined;
    setAuth(user !== undefined);
    setUsername(user ?? "");
    setPassword("");
  }

  function clearFeedback() {
    setError(undefined);
    setInvalidUrl(false);
    setTestResult(undefined);
    setSaved(false);
  }

  function testFeedback() {
    const result = testResult();
    if (!result) return i18n.t("settings.proxy.testHint");
    return i18n.t(result.via_proxy ? "settings.proxy.testProxied" : "settings.proxy.testDirect", {
      ms: result.elapsed_ms,
    });
  }

  async function load(signal?: AbortSignal) {
    clearFeedback();
    setMode(undefined);
    try {
      const settings = await props.client.readProxySettings(signal);
      if (!signal?.aborted) apply(settings);
    } catch (cause) {
      if (!signal?.aborted) setError(describeError(cause, i18n.t));
    }
  }

  createEffect(
    () => props.client,
    () => {
      const controller = new AbortController();
      void load(controller.signal);
      return () => controller.abort();
    },
  );

  async function submit(action: "test" | "save") {
    const selected = mode();
    if (!selected || pending()) return;
    clearFeedback();
    setPending(action);
    const draft: ProxySettingsInput =
      selected === "custom"
        ? {
            mode: selected,
            url: url(),
            username: auth() ? username() : undefined,
            password: auth() && password() ? password() : undefined,
          }
        : { mode: selected };
    try {
      if (action === "test") {
        setTestResult(await props.client.testProxySettings(draft, testController.signal));
      } else {
        apply(await props.client.saveProxySettings(draft));
        setSaved(true);
      }
    } catch (cause) {
      if (selected === "custom" && cause instanceof ApiError && cause.code === "invalid_proxy") {
        setInvalidUrl(true);
      } else {
        setError(
          refusalText(i18n.t, cause, {
            invalid_proxy_credentials: "settings.proxy.invalidCredentials",
            proxy_auth_failed: "settings.proxy.authFailed",
            proxy_test_failed: "settings.proxy.testFailed",
            proxy_test_timeout: "settings.proxy.testTimeout",
          }),
        );
      }
    } finally {
      setPending(undefined);
    }
  }

  return (
    <Section
      id="settings-proxy"
      title={i18n.t("settings.nav.proxy")}
      description={i18n.t("settings.proxy.description")}
    >
      {mode() ? (
        <form
          class="space-y-4"
          onSubmit={(event) => {
            event.preventDefault();
            void submit("save");
          }}
        >
          <fieldset
            class="min-w-0 space-y-2"
            aria-labelledby="settings-proxy"
            disabled={!!pending()}
          >
            {(["system", "custom", "none"] as const).map((option) => (
              <div
                class={cn(
                  "rounded-lg border transition-colors",
                  mode() === option ? SELECTED_OPTION : "border-border hover:bg-muted/50",
                )}
              >
                <label class="flex cursor-pointer items-start gap-3 p-4">
                  <input
                    type="radio"
                    name="proxy"
                    value={option}
                    class="mt-0.5 size-4 shrink-0 accent-primary"
                    checked={mode() === option}
                    onChange={() => {
                      clearFeedback();
                      setPassword("");
                      setMode(option);
                    }}
                  />
                  <span class="grid gap-1 text-sm">
                    <span class="font-medium">{i18n.t(`settings.proxy.${option}`)}</span>
                    <span class="text-[13px] leading-5 text-muted-foreground">
                      {i18n.t(`settings.proxy.${option}Hint`)}
                    </span>
                  </span>
                </label>
                {option === "custom" && mode() === option && (
                  <div class="grid max-w-xl gap-3 pr-4 pb-4 pl-11 text-sm">
                    <div class="grid grid-cols-[7rem_minmax(0,1fr)] items-end gap-3">
                      <label class="grid gap-1.5 font-medium">
                        {i18n.t("settings.proxy.protocol")}
                        <Select
                          value={protocol() === "http" ? "http" : "socks5"}
                          class="w-full rounded-md data-[size=default]:h-10"
                          onValueChange={(next) => {
                            if (!next) return;
                            clearFeedback();
                            setPassword("");
                            setProtocol(next);
                          }}
                        >
                          <SelectItem value="http">HTTP</SelectItem>
                          <SelectItem value="socks5">SOCKS5</SelectItem>
                        </Select>
                      </label>
                      <label class="grid min-w-0 gap-1.5 font-medium">
                        {i18n.t("settings.proxy.url")}
                        <Input
                          id="proxy-url"
                          class="bg-background font-mono font-normal"
                          aria-invalid={ariaState(invalidUrl())}
                          aria-describedby={invalidUrl() ? "proxy-url-error" : undefined}
                          autocomplete="off"
                          spellcheck="false"
                          required
                          maxlength={512}
                          placeholder={protocol() === "http" ? "127.0.0.1:7890" : "127.0.0.1:1080"}
                          value={address()}
                          onInput={(event) => {
                            clearFeedback();
                            setPassword("");
                            updateAddress(event.currentTarget.value);
                          }}
                        />
                      </label>
                    </div>
                    {invalidUrl() && (
                      <p id="proxy-url-error" role="alert" class="text-destructive">
                        {i18n.t("settings.proxy.invalid")}
                      </p>
                    )}
                    <label class="flex cursor-pointer items-center gap-2">
                      <input
                        type="checkbox"
                        class="size-4 accent-primary"
                        checked={auth()}
                        onChange={(event) => {
                          clearFeedback();
                          setPassword("");
                          setAuth(event.currentTarget.checked);
                        }}
                      />
                      {i18n.t("settings.proxy.auth")}
                    </label>
                    {auth() && (
                      <div class="grid gap-3 sm:grid-cols-2">
                        <label class="grid min-w-0 gap-1.5 font-medium">
                          {i18n.t("settings.proxy.username")}
                          <Input
                            class="bg-background font-normal"
                            autocomplete="off"
                            spellcheck="false"
                            required
                            value={username()}
                            onInput={(event) => {
                              clearFeedback();
                              setUsername(event.currentTarget.value);
                            }}
                          />
                        </label>
                        <label class="grid min-w-0 gap-1.5 font-medium">
                          {i18n.t("settings.proxy.password")}
                          <Input
                            class="bg-background font-normal"
                            type="password"
                            autocomplete="new-password"
                            required={!canKeepPassword()}
                            placeholder={
                              canKeepPassword() ? i18n.t("settings.proxy.keepPassword") : ""
                            }
                            value={password()}
                            onInput={(event) => {
                              clearFeedback();
                              setPassword(event.currentTarget.value);
                            }}
                          />
                        </label>
                      </div>
                    )}
                  </div>
                )}
              </div>
            ))}
          </fieldset>
          <div class="flex flex-wrap items-center gap-3">
            <Button type="submit" disabled={!!pending()}>
              {pending() === "save" ? i18n.t("settings.saving") : i18n.t("common.save")}
            </Button>
            <Button
              type="button"
              variant="outline"
              disabled={!!pending()}
              onClick={(event) => {
                if (event.currentTarget.form?.reportValidity()) void submit("test");
              }}
            >
              {pending() === "test"
                ? i18n.t("settings.proxy.testing")
                : i18n.t("settings.proxy.test")}
            </Button>
            {error() ? (
              <span role="alert" class="min-w-40 flex-1 text-sm text-destructive">
                {error()}
              </span>
            ) : (
              <span
                role="status"
                class={cn(
                  "min-w-40 flex-1 text-sm",
                  testResult() ? "text-emerald-700 dark:text-emerald-400" : "text-muted-foreground",
                )}
              >
                {saved() ? i18n.t("context.saved") : testFeedback()}
              </span>
            )}
          </div>
        </form>
      ) : error() ? (
        <>
          <p role="alert" class="text-sm text-destructive">
            {error()}
          </p>
          <Button variant="outline" onClick={() => void load()}>
            {i18n.t("common.retry")}
          </Button>
        </>
      ) : (
        <p role="status" class="text-sm">
          {i18n.t("common.loading")}
        </p>
      )}
    </Section>
  );
}
