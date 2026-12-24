/**
 * index.js (ESM)
 * Native Fetch API worker router for Anivexa-API.
 * Exposes GET /episodes/:anilistId/stream for progressive SSE episode loading
 * while delegating existing routes and provider orchestration to core/episode-strategy.js.
 */

import * as episodeStrategy from './core/episode-strategy.js';
import { createProgressiveEpisodesResponse } from './progressive-loader.js';

const STREAM_ROUTE_REGEX = /^\/episodes\/([^/]+)\/stream\/?$/;

export async function handleRequest(request, context = {}) {
  const url = new URL(request.url);
  const pathname = url.pathname;
  const clientSignal = context.clientSignal || request.signal;

  // Progressive SSE route: GET /episodes/:anilistId/stream
  const streamMatch = pathname.match(STREAM_ROUTE_REGEX);
  if (streamMatch && request.method === 'GET') {
    const anilistId = decodeURIComponent(streamMatch[1]);
    const providersParam = url.searchParams.get('providers') || '';
    const requestedProviders = providersParam
      .split(',')
      .map((p) => p.trim())
      .filter(Boolean);

    return createProgressiveEpisodesResponse({
      anilistId,
      requestedProviders,
      episodeStrategy,
      clientSignal,
    });
  }

  // Delegate all other routes to existing handler in core/episode-strategy.js or router
  if (typeof episodeStrategy.handleRequest === 'function') {
    return episodeStrategy.handleRequest(request, { ...context, clientSignal });
  }

  if (typeof episodeStrategy.routeRequest === 'function') {
    return episodeStrategy.routeRequest(request, { ...context, clientSignal });
  }

  return new Response(JSON.stringify({ status: 'ok', route: pathname }), {
    status: 200,
    headers: { 'Content-Type': 'application/json' },
  });
}

export default { fetch: handleRequest };
