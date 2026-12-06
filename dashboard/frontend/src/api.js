import { useEffect, useState } from "react";

export async function getJSON(path) {
  const res = await fetch(path);
  if (!res.ok) {
    const body = await res.json().catch(() => ({}));
    throw new Error(body.detail || `${path} returned ${res.status}`);
  }
  return res.json();
}

// Fetches `path` and refetches whenever `version` changes; keeps the previous data while reloading.
export function useApi(path, version = 0) {
  const [state, setState] = useState({ data: null, error: null });
  useEffect(() => {
    if (!path) {
      setState({ data: null, error: null });
      return undefined;
    }
    let cancelled = false;
    getJSON(path)
      .then((data) => !cancelled && setState({ data, error: null }))
      .catch((err) => !cancelled && setState((s) => ({ data: s.data, error: err.message })));
    return () => {
      cancelled = true;
    };
  }, [path, version]);
  return state;
}

// Server-sent events from the API: `version` increases each time Spark writes new output.
export function useLiveVersion() {
  const [live, setLive] = useState({ version: 0, connected: false });
  useEffect(() => {
    const source = new EventSource("/api/stream");
    source.addEventListener("update", (e) => {
      const { version } = JSON.parse(e.data);
      setLive({ version, connected: true });
    });
    source.onopen = () => setLive((s) => ({ ...s, connected: true }));
    source.onerror = () => setLive((s) => ({ ...s, connected: false }));
    return () => source.close();
  }, []);
  return live;
}

export function useNow(intervalMs = 1000) {
  const [now, setNow] = useState(Date.now());
  useEffect(() => {
    const id = setInterval(() => setNow(Date.now()), intervalMs);
    return () => clearInterval(id);
  }, [intervalMs]);
  return now;
}
