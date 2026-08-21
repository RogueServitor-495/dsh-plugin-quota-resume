// dsh-plugin-quota-resume — host half.
//
// Delayed auto-resume for quota-exhausted agent runs. When a model request
// fails with the canonical QUOTA code, the plugin records a durable
// pending-resume entry and wakes the agent with a continuation message once
// the provider's quota window has reset (lib/resume.js).
//
// Quota data (provider mapping, credential resolution, quota windows with
// resetsAt) comes from the optional `deepseekUsageQuota` cordis service
// provided by `dsh-plugin-deepseek-usage`; without it the plugin falls back
// to a configurable default delay. No core dsh package is modified — only
// public events (`agent/request-error`) and the public Agent API
// (`followup`) are used.
//
// Configuration comes from the cordis.patch.yml row:
//   - insert:
//       - id: quota-resume
//         name: 'dsh-plugin-quota-resume'
//         config: { enabled: true, maxAttempts: 2, defaultRetryDelayMs: 1800000 }
// @ts-check

import { installQuotaResume } from "./resume.js";

/** Cordis plugin name. */
const name = "quota-resume";

/**
 * Plugin configuration (from the cordis row `config:`).
 * @typedef {{
 *   enabled: boolean,
 *   maxAttempts: number,
 *   defaultRetryDelayMs: number
 * }} Config
 */

/** @returns {Config} */
function defaultConfig() {
  return {
    enabled: false,
    maxAttempts: 2,
    defaultRetryDelayMs: 1_800_000
  };
}

/** @param {unknown} raw @returns {Config} */
function normalizeConfig(raw) {
  const fallback = defaultConfig();
  const r = raw && typeof raw === "object" ? raw : {};
  return {
    enabled: typeof r.enabled === "boolean" ? r.enabled : fallback.enabled,
    maxAttempts: typeof r.maxAttempts === "number" && Number.isInteger(r.maxAttempts) && r.maxAttempts >= 1
      ? r.maxAttempts
      : fallback.maxAttempts,
    defaultRetryDelayMs: typeof r.defaultRetryDelayMs === "number" && Number.isFinite(r.defaultRetryDelayMs) && r.defaultRetryDelayMs >= 10_000
      ? r.defaultRetryDelayMs
      : fallback.defaultRetryDelayMs
  };
}

/** @param {import("@deepseek-ai/cordis").Context} ctx @param {unknown} [pluginConfig] */
function apply(ctx, pluginConfig = {}) {
  const config = normalizeConfig(pluginConfig);

  ctx.effect(() => {
    const disposers = [];

    // Optional data source: the `deepseekUsageQuota` service provided by
    // dsh-plugin-deepseek-usage (load this row AFTER it). Absent → null-
    // returning fallbacks → the plugin waits defaultRetryDelayMs instead of
    // the exact quota reset time.
    const quota = ctx.get("deepseekUsageQuota");
    const dataSource = quota === void 0 ? "none (fallback delay)" : "deepseekUsageQuota service";

    disposers.push(installQuotaResume(ctx, {
      getConfig: () => config,
      mapProvider: (providerHint) => quota?.mapProvider(providerHint) ?? null,
      resolveApiKey: (providerId) => quota?.resolveApiKey(providerId) ?? Promise.resolve(null),
      fetchQuotaWindows: (providerId, key) => quota?.fetchQuotaWindows(providerId, key) ?? Promise.resolve(null)
    }));

    ctx.logger.info(
      `quota-resume: ${config.enabled ? "enabled" : "disabled"} (maxAttempts=${config.maxAttempts}, defaultRetryDelayMs=${config.defaultRetryDelayMs}); data source: ${dataSource}`
    );

    return () => {
      for (const dispose of disposers) {
        try {
          dispose();
        } catch {
          /* best-effort teardown */
        }
      }
    };
  }, "quota-resume: lifecycle");
}

export { apply, name };
