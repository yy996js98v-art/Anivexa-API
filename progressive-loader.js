
const ALL_PROVIDERS = [
  'anihq',
  'reanime',
  'anikoto',
  'animegg',
  'animenosub',
  'anizone',
  'pahenime',
  'kaa',
  'animedunya',
  'animeonsen',
  'anipm',
  'animeheaven',
  'mmani',
  'animesalt',
];

const TIMEOUT_MS = 12000;
const encoder = new TextEncoder();

export function createProgressiveEpisodesResponse({
  anilistId,
  requestedProviders = [],
  episodeStrategy,
  clientSignal,
}) {
  const { resolveProviders, buildFilteredEpisodesWithCache } =
    episodeStrategy;

  if (
    typeof resolveProviders !== 'function' ||
    typeof buildFilteredEpisodesWithCache !== 'function'
  ) {
    return new Response('Provider functions unavailable', { status: 500 });
  }

  const selected = requestedProviders.length
    ? [...resolveProviders(requestedProviders).resolved]
    : ALL_PROVIDERS;

  let cancelled = false;

  const stream = new ReadableStream({
    async start(controller) {
      const send = (event, data) => {
        if (cancelled) return;

        try {
          controller.enqueue(
            encoder.encode(
              `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`
            )
          );
        } catch {
          cancelled = true;
        }
      };

      const abort = () => {
        cancelled = true;
        try {
          controller.close();
        } catch {}
      };

      clientSignal?.addEventListener('abort', abort, { once: true });

      send('init', {
        total: selected.length,
        providers: selected,
      });

      let completed = 0;

      await Promise.all(
        selected.map(async (provider) => {
          if (cancelled) return;

          send('provider-started', { provider });

          try {
            const result = await Promise.race([
              buildFilteredEpisodesWithCache(
                anilistId,
                new Set([provider]),
                undefined,
                undefined
              ),
              new Promise((_, reject) =>
                setTimeout(
                  () => reject(new Error('Provider timed out')),
                  TIMEOUT_MS
                )
              ),
            ]);

            const episodes = result[provider];

            if (episodes?.error) {
              send('provider-error', {
                provider,
                error: episodes.error,
              });
            } else {
              send('provider-success', {
                provider,
                result: episodes,
              });
            }
          } catch (error) {
            send('provider-error', {
              provider,
              error: error.message,
            });
          } finally {
            completed++;
            send('progress', {
              completed,
              total: selected.length,
            });
          }
        })
      );

      if (!cancelled) {
        send('complete', {
          completed,
          total: selected.length,
        });

        clientSignal?.removeEventListener('abort', abort);
        controller.close();
      }
    },

    cancel() {
      cancelled = true;
    },
  });

  return new Response(stream, {
    headers: {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache, no-transform',
      Connection: 'keep-alive',
      'Access-Control-Allow-Origin': '*',
    },
  });
}
