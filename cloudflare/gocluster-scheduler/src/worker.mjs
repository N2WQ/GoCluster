// The scheduler cannot select a different repository, workflow or ref.
const api = "https://api.github.com";
const repo = "N2WQ/GoCluster";
const encode = text => new TextEncoder().encode(text);
const base64url = bytes => btoa(String.fromCharCode(...bytes))
  .replaceAll("+", "-").replaceAll("/", "_").replace(/=+$/, "");

async function sign(env, now) {
  const der = Uint8Array.from(atob(env.APP_KEY_PKCS8), c => c.charCodeAt(0));
  const key = await crypto.subtle.importKey("pkcs8", der,
    { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" }, false, ["sign"]);
  const seconds = Math.floor(now / 1000);
  const payload = { iss: env.APP_ID, iat: seconds - 60, exp: seconds + 300 };
  const data = [{ alg: "RS256", typ: "JWT" }, payload]
    .map(v => base64url(encode(JSON.stringify(v)))).join(".");
  const signature = await crypto.subtle.sign(key.algorithm.name, key, encode(data));
  return data + "." + base64url(new Uint8Array(signature));
}

async function post(path, bearer, body, status) {
  const response = await fetch(api + path, {
    method: "POST", redirect: "manual", signal: AbortSignal.timeout(10000),
    headers: {
      "User-Agent": "GoCluster-Scheduler",
      "X-GitHub-Api-Version": "2026-03-10",
      "Content-Type": "application/json",
      Accept: "application/vnd.github+json",
      Authorization: "Bearer " + bearer,
    },
    body: JSON.stringify(body),
  });
  if (response.status !== status || !response.body) throw new Error();
  const decoder = new TextDecoder();
  let text = "";
  let size = 0;
  for await (const chunk of response.body) {
    size += chunk.length;
    if (size > 16384) throw new Error();
    text += decoder.decode(chunk, { stream: true });
  }
  return JSON.parse(text + decoder.decode());
}

export default {
  async scheduled(event, env) {
    // Cloudflare assigns a second within the cron minute (observed :30:49).
    // Keep the original instant for future checks and the minute for expiry.
    const scheduled = event.scheduledTime;
    const slot = Math.floor(scheduled / 60000) * 60000;
    const time = new Date(slot);
    const current = () => Date.now() >= scheduled && Date.now() < slot + 3600000;
    if (event.cron !== "30 8-23 * * *" || !Number.isSafeInteger(scheduled) ||
        slot % 3600000 !== 1800000 || time.getUTCHours() < 8 || !current()) {
      throw new Error("Invalid or expired release slot");
    }
    const stamp = time.toISOString();
    let failure = "authentication failed";
    try {
      if (![env.APP_ID, env.INSTALLATION_ID].every(id =>
        typeof id === "string" && /^[1-9][0-9]{0,19}$/.test(id))) throw new Error();
      const auth = await post("/app/installations/" + env.INSTALLATION_ID + "/access_tokens",
        await sign(env, Date.now()), {
          repositories: ["GoCluster"], permissions: { actions: "write" },
        }, 201);
      if (typeof auth.token !== "string" || !/^\S+$/.test(auth.token)) throw new Error();
      failure = "slot expired";
      if (!current()) throw new Error();
      // A lost reply can follow acceptance. Never retry the dispatch here.
      failure = "dispatch unconfirmed";
      const run = await post("/repos/" + repo + "/actions/workflows/release.yml/dispatches",
        auth.token, { ref: "main", inputs: { slot: stamp } }, 200);
      if (!Number.isSafeInteger(run.workflow_run_id) || run.workflow_run_id < 1) throw new Error();
      console.log("Release check requested", stamp, run.workflow_run_id);
    } catch {
      // Never propagate credentials, response text or exception details.
      throw new Error("Release scheduler " + stamp + " " + failure);
    }
  },
};
