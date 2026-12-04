import { ChevronLeft, ChevronRight, Download, Loader2 } from "@lucide/solid";
import { createEffect, createMemo, createSignal } from "solid-js";

import { DismissibleNotice } from "@/components/ocg/primitives/dismissible-notice";
import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogTitle } from "@/components/ui/dialog";
import type { View } from "@/lib/ui-state";
import type { ChatImage } from "../contracts";
import { useI18n } from "../i18n";
import { useOcgApiUrl } from "../profile/api-url";

function imageSource(url: string, baseUrl: string | null): string | null {
  if (
    /^\/api\/v1\/attachments\/[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\/content$/.test(
      url,
    )
  )
    return baseUrl ? `${baseUrl.replace(/\/$/, "")}${url}` : url;
  if (
    /^data:image\/(png|jpeg|gif|webp);base64,[A-Za-z0-9+/=]+$/.test(url) &&
    url.length <= 6 * 1024 * 1024
  )
    return url;
  try {
    const parsed = new URL(url);
    return (parsed.protocol === "https:" || parsed.protocol === "http:") && url.length <= 8192
      ? parsed.href
      : null;
  } catch {
    return null;
  }
}

function ImagePreview(props: {
  src: string;
  name: string;
  large?: boolean;
  compact?: boolean;
  thumbnail?: boolean;
}) {
  const i18n = useI18n();
  const [failedSrc, setFailedSrc] = createSignal<string>();
  return failedSrc() === props.src ? (
    <span class="flex h-full min-h-8 items-center justify-center px-1 text-xs text-muted-foreground">
      {i18n.t("chat.imageUnavailable")}
    </span>
  ) : (
    <img
      src={props.src}
      alt={props.name}
      width={(props.large === undefined ? false : props.large) ? 1000 : 160}
      height={(props.large === undefined ? false : props.large) ? 750 : 112}
      loading="lazy"
      decoding="async"
      onError={(event) => setFailedSrc(event.currentTarget.getAttribute("src") ?? props.src)}
      class={
        (props.large === undefined ? false : props.large)
          ? "max-h-[65vh] w-full object-contain"
          : props.thumbnail
            ? "size-full object-cover"
            : (props.compact === undefined ? false : props.compact)
              ? "size-8 object-cover"
              : "h-28 w-full object-contain"
      }
    />
  );
}

function ThumbnailStrip(props: { children: View }) {
  const i18n = useI18n();
  const [viewport, setViewport] = createSignal<HTMLDivElement>();
  const [track, setTrack] = createSignal<HTMLDivElement>();
  const [overflow, setOverflow] = createSignal({ previous: false, next: false });
  function updateOverflow() {
    const el = viewport();
    if (!el) return;
    const distance = Math.abs(el.scrollLeft);
    setOverflow({
      previous: distance > 1,
      next: el.scrollWidth - el.clientWidth - distance > 1,
    });
  }
  createEffect(
    () => [viewport(), track()] as const,
    ([el, inner]) => {
      if (!el || !inner) return;
      const observer = new ResizeObserver(updateOverflow);
      observer.observe(el);
      observer.observe(inner);
      return () => observer.disconnect();
    },
  );
  function scroll(direction: number) {
    const el = viewport();
    if (!el) return;
    const sign = getComputedStyle(el).direction === "rtl" ? -1 : 1;
    el.scrollBy({
      left: direction * sign * Math.max(112, el.clientWidth - 40),
      behavior: window.matchMedia("(prefers-reduced-motion: reduce)").matches
        ? "instant"
        : "smooth",
    });
  }
  return (
    <div class="relative w-full min-w-0">
      <div
        ref={setViewport}
        role="group"
        aria-label={i18n.t("chat.messageImages")}
        class="overflow-x-auto overscroll-x-contain rounded-xl [scrollbar-width:none]"
        onScroll={updateOverflow}
      >
        <div ref={setTrack} class="flex w-max min-w-full justify-end gap-2 py-0.5">
          {props.children}
        </div>
      </div>
      {overflow().previous && (
        <Button
          type="button"
          size="icon-xs"
          variant="outline"
          class="absolute start-1 top-1/2 size-8 -translate-y-1/2 rounded-full bg-background/95 shadow-sm"
          aria-label={i18n.t("chat.previousImage")}
          onClick={() => scroll(-1)}
        >
          <ChevronLeft class="size-4 rtl:rotate-180" />
        </Button>
      )}
      {overflow().next && (
        <Button
          type="button"
          size="icon-xs"
          variant="outline"
          class="absolute end-1 top-1/2 size-8 -translate-y-1/2 rounded-full bg-background/95 shadow-sm"
          aria-label={i18n.t("chat.nextImage")}
          onClick={() => scroll(1)}
        >
          <ChevronRight class="size-4 rtl:rotate-180" />
        </Button>
      )}
    </div>
  );
}

export function ImageGallery(props: {
  images?: readonly ChatImage[];
  compact?: boolean;
  strip?: boolean;
}) {
  const baseUrl = useOcgApiUrl();
  const i18n = useI18n();
  const [selected, setSelected] = createSignal<number | null>(null);
  const [downloading, setDownloading] = createSignal(false);
  const [error, setError] = createSignal<string | null>(null);
  const items = createMemo(() =>
    (props.images ?? []).flatMap((image) => {
      const src = imageSource(image.url, baseUrl());
      return src ? [{ ...image, src }] : [];
    }),
  );
  const active = createMemo(() => {
    const index = selected();
    return index === null ? undefined : items()[index];
  });
  return (
    <>
      {(() => {
        if (!items().length) return null;
        async function download() {
          const image = active();
          if (!image || downloading()) return;
          setDownloading(true);
          setError(null);
          try {
            const response = await fetch(image.src);
            if (!response.ok) throw new Error(i18n.t("chat.imageUnavailable"));
            const url = URL.createObjectURL(await response.blob());
            const link = document.createElement("a");
            link.href = url;
            const suffix =
              /^(?:image\/)(png|jpeg|gif|webp)$/i.exec(
                response.headers.get("content-type") ?? image.media_type,
              )?.[1] ?? "png";
            link.download = image.name.includes(".") ? image.name : `${image.name}.${suffix}`;
            link.click();
            setTimeout(() => URL.revokeObjectURL(url), 1000);
          } catch {
            setError(i18n.t("chat.imageDownloadFailed"));
          } finally {
            setDownloading(false);
          }
        }
        const thumbnails = () =>
          items().map((image, index) => (
            <button
              type="button"
              class={
                props.strip
                  ? "size-24 shrink-0 overflow-hidden rounded-xl border border-border bg-muted/30 hover:border-ring focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-ring sm:size-28"
                  : props.compact
                    ? "size-8 overflow-hidden rounded border border-border"
                    : "overflow-hidden rounded-md border border-border bg-muted/30 hover:border-ring"
              }
              aria-label={i18n.t("chat.previewImage", { name: image.name })}
              onClick={() => {
                setSelected(index);
                setError(null);
              }}
            >
              <ImagePreview
                src={image.src}
                name={image.name}
                compact={props.compact}
                thumbnail={props.strip}
              />
            </button>
          ));
        return (
          <>
            {props.strip ? (
              <ThumbnailStrip>{thumbnails()}</ThumbnailStrip>
            ) : (
              <div
                role="group"
                class={
                  (props.compact === undefined ? false : props.compact)
                    ? "flex shrink-0 gap-1"
                    : "mt-2 grid max-w-lg grid-cols-2 gap-2 sm:grid-cols-3"
                }
                aria-label={i18n.t("chat.messageImages")}
              >
                {thumbnails()}
              </div>
            )}
            <Dialog
              open={Boolean(active())}
              onOpenChange={(open) => {
                if (!open) setSelected(null);
              }}
            >
              <DialogContent class="sm:max-w-3xl">
                <DialogTitle class="pr-10 text-sm normal-case">{active()?.name}</DialogTitle>
                {active() && <ImagePreview src={active()!.src} name={active()!.name} large />}
                <div class="flex items-center justify-between gap-2">
                  <div class="flex items-center gap-2">
                    <Button
                      type="button"
                      size="icon-xs"
                      variant="outline"
                      disabled={selected() === 0}
                      aria-label={i18n.t("chat.previousImage")}
                      onClick={() => {
                        setSelected((index) => Math.max(0, (index ?? 0) - 1));
                        setError(null);
                      }}
                    >
                      <ChevronLeft class="size-4" />
                    </Button>
                    <span class="text-xs text-muted-foreground">
                      {(selected() ?? 0) + 1} / {items().length}
                    </span>
                    <Button
                      type="button"
                      size="icon-xs"
                      variant="outline"
                      disabled={selected() === items().length - 1}
                      aria-label={i18n.t("chat.nextImage")}
                      onClick={() => {
                        setSelected((index) => Math.min(items().length - 1, (index ?? 0) + 1));
                        setError(null);
                      }}
                    >
                      <ChevronRight class="size-4" />
                    </Button>
                  </div>
                  <Button
                    type="button"
                    size="xs"
                    variant="outline"
                    disabled={downloading()}
                    onClick={() => void download()}
                  >
                    {downloading() ? (
                      <Loader2 class="size-3 animate-spin" />
                    ) : (
                      <Download class="size-3" />
                    )}
                    {i18n.t("chat.downloadImage")}
                  </Button>
                </div>
                {error() && (
                  <DismissibleNotice message={error()!} class="text-xs text-destructive">
                    {error()}
                  </DismissibleNotice>
                )}
              </DialogContent>
            </Dialog>
          </>
        );
      })()}
    </>
  );
}
