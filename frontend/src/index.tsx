import { render } from "@solidjs/web";
import { createEffect, createSignal, onCleanup, Show } from "solid-js";
import { DEFAULT_LOCALE, isLocale } from "@/components/ocg/i18n/locale";
import { type ApiClient, ApiError, createApiClient } from "@/components/ocg/runtime/api-client";
import type { OperatorConsoleProps } from "@/components/ocg/session/operator-console";
import "../styles/globals.css";
import { ThemeProvider } from "@/components/ocg/appearance/theme-provider";
import { I18nProvider } from "@/components/ocg/i18n";
import { OperatorConsole } from "@/components/ocg/session/operator-console";

type OperatorSession = Awaited<ReturnType<ApiClient["readSession"]>>;

function unauthorized(error: unknown) {
  return error instanceof ApiError && error.status === 401;
}

function SessionLoading() {
  const language = document.documentElement.lang;
  const locale = isLocale(language) ? language : DEFAULT_LOCALE;
  return (
    <main class="flex flex-1 items-center justify-center">
      <p role="status" class="flex items-center gap-2 text-sm text-muted-foreground">
        <span
          aria-hidden="true"
          class="size-4 rounded-full border-2 border-primary border-t-transparent motion-safe:animate-spin"
        />
        {locale === "zh-CN" ? "正在检查此会话…" : "Checking this session…"}
      </p>
    </main>
  );
}

function App() {
  const [phase, setPhase] = createSignal<OperatorConsoleProps["phase"] | null>(null);
  const [session, setSession] = createSignal<OperatorSession | null>(null);
  const [health, setHealth] = createSignal<OperatorConsoleProps["health"]>(null);
  const [signingOut, setSigningOut] = createSignal(false);
  const [signOutErrorCode, setSignOutErrorCode] = createSignal<string | null>(null);
  const newClient = () =>
    createApiClient({
      baseUrl: window.location.origin,
      fetch: window.fetch.bind(window),
      csrfToken: () => session()?.csrfToken ?? "",
    });
  const [client, setClient] = createSignal(newClient());

  const initial = new AbortController();
  function openSession(signed: OperatorSession) {
    setSession(signed);
    setPhase("in");
  }

  function leaveSession(next: "out" | "token" | "unreachable") {
    if (session()) {
      client().close();
      setClient(newClient());
    }
    setSession(null);
    setHealth(null);
    setPhase(next);
  }

  void client()
    .probeSession(initial.signal)
    .then(
      (signed) => {
        if (initial.signal.aborted) return;
        if (signed) openSession(signed);
        else leaveSession("token");
      },
      () => {
        if (!initial.signal.aborted) leaveSession("unreachable");
      },
    );
  async function signIn(token: string) {
    const signed = await client().signInWithToken(token, initial.signal);
    if (!initial.signal.aborted) openSession(signed);
  }
  onCleanup(() => {
    initial.abort();
    client().close();
  });

  createEffect(
    () => phase() === "in" && !signingOut(),
    (active) => {
      if (!active) return;
      const activeClient = client();
      const controller = new AbortController();
      const { signal } = controller;
      let reading = false;

      const read = async () => {
        if (reading) return;
        reading = true;
        try {
          const answer = await activeClient.readHealth(signal);
          if (!signal.aborted) setHealth(answer);
        } catch (error: unknown) {
          if (signal.aborted) return;
          setHealth(null);
          if (!unauthorized(error)) return;
          try {
            const renewed = await activeClient.probeSession(signal);
            if (signal.aborted) return;
            if (!renewed) {
              leaveSession("token");
              return;
            }
            openSession(renewed);
          } catch {
            if (!signal.aborted) leaveSession("unreachable");
            return;
          }
          try {
            const answer = await activeClient.readHealth(signal);
            if (!signal.aborted) setHealth(answer);
          } catch (retry: unknown) {
            if (!signal.aborted && unauthorized(retry)) leaveSession("unreachable");
          }
        } finally {
          reading = false;
        }
      };

      const unsubscribe = activeClient.subscribeCatalog(
        () => void read(),
        () => {
          if (!signal.aborted) setHealth(null);
        },
      );
      const timer = setInterval(() => void read(), 5000);
      void read();
      return () => {
        controller.abort();
        clearInterval(timer);
        unsubscribe();
      };
    },
  );

  async function signOut() {
    if (phase() !== "in" || signingOut()) return;
    setSigningOut(true);
    setSignOutErrorCode(null);
    const revoke = async () => {
      try {
        return await client().signOutBrowserSession(initial.signal);
      } catch (error: unknown) {
        if (unauthorized(error)) return null;
        throw error;
      }
    };
    try {
      let next = await revoke();
      if (initial.signal.aborted) return;
      if (next === null) {
        const renewed = await client().probeSession(initial.signal);
        if (initial.signal.aborted) return;
        if (renewed) {
          openSession(renewed);
          next = (await revoke()) ?? "out";
        } else {
          next = "token";
        }
      }
      if (!initial.signal.aborted) leaveSession(next);
    } catch (error: unknown) {
      if (initial.signal.aborted) return;
      setSignOutErrorCode(error instanceof ApiError ? error.code : "invalid_response");
    } finally {
      if (!initial.signal.aborted) setSigningOut(false);
    }
  }

  return (
    <Show when={phase()} fallback={<SessionLoading />}>
      {(currentPhase) => (
        <ThemeProvider>
          <I18nProvider fallback={<SessionLoading />}>
            <OperatorConsole
              phase={currentPhase()}
              client={client()}
              health={health()}
              sessionExpiresAtUs={session()?.expiresAtUs ?? null}
              signingOut={signingOut()}
              signOutErrorCode={signOutErrorCode()}
              signIn={signIn}
              signOut={signOut}
            />
          </I18nProvider>
        </ThemeProvider>
      )}
    </Show>
  );
}

const root = document.getElementById("root");
if (root) render(() => <App />, root);
