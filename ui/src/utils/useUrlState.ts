import {
  createContext,
  createElement,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import type { Dispatch, ReactNode, SetStateAction } from "react";
import { useLocation, useNavigate } from "react-router-dom";
type Changes = Record<string, string | null>;
type Patch = (
  changes: Changes | ((current: URLSearchParams) => Changes),
  replace?: boolean,
) => void;
const Context = createContext<{ params: URLSearchParams; patch: Patch } | null>(
  null,
);
/** One writer merges non-secret view state into the current route. */
export function UrlStateProvider({ children }: { children: ReactNode }) {
  const location = useLocation(),
    navigate = useNavigate();
  const current = useRef(location);
  current.current = location;
  const params = useMemo(
    () => new URLSearchParams(location.search),
    [location.search],
  );
  const patch: Patch = useCallback(
    (changes, replace = false) => {
      const route = current.current;
      const next = new URLSearchParams(route.search);
      const values = typeof changes === "function" ? changes(next) : changes;
      for (const [key, value] of Object.entries(values))
        if (value === null || value === "") next.delete(key);
        else next.set(key, value);
      const search = next.size ? "?" + next.toString() : "";
      if (search === route.search) return;
      current.current = { ...route, search };
      navigate(
        { pathname: route.pathname, search, hash: route.hash },
        { replace },
      );
    },
    [navigate],
  );
  return createElement(
    Context.Provider,
    { value: { params, patch } },
    children,
  );
}
export function useUrlState() {
  const value = useContext(Context);
  if (!value) throw Error("URL state requires UrlStateProvider");
  return value;
}
export function decodeViewState<T>(raw: string | null, fallback: T): T {
  if (raw === null) return fallback;
  try {
    const decoded = typeof fallback === "string" ? raw : JSON.parse(raw);
    if (
      fallback === null ||
      (Array.isArray(fallback)
        ? Array.isArray(decoded)
        : typeof decoded === typeof fallback)
    )
      return decoded;
  } catch {}
  return fallback;
}
export function useViewState<T>(
  key: string,
  fallback: T,
  replace = false,
): [T, Dispatch<SetStateAction<T>>] {
  const { params, patch } = useUrlState();
  const defaultJson = JSON.stringify(fallback);
  const setValue: Dispatch<SetStateAction<T>> = useCallback(
    (next) =>
      patch((current) => {
        const initial = JSON.parse(defaultJson) as T;
        const previous = decodeViewState(current.get(key), initial);
        const resolved =
          typeof next === "function"
            ? (next as (value: T) => T)(previous)
            : next;
        return {
          [key]:
            JSON.stringify(resolved) === defaultJson
              ? null
              : typeof initial === "string"
                ? String(resolved)
                : JSON.stringify(resolved),
        };
      }, replace),
    [patch, key, defaultJson, replace],
  );
  return [decodeViewState(params.get(key), fallback), setValue];
}

/**
 * Text-input view state. The input reads a local draft, so every keystroke
 * renders synchronously; router navigation is deferred, and a controlled
 * input fed from the URL re-renders stale text, moves the caret to the end
 * and drops keystrokes. The URL follows after typing pauses, replacing the
 * current history entry. Pass `immediate` for discrete actions (a Clear
 * button, a preset) so the URL is written at once. URL changes this hook did
 * not write (Back, a shared link) still replace the draft.
 */
export function useTextViewState(
  key: string,
  fallback: string,
  delayMs = 300,
): [string, (value: string, immediate?: boolean) => void] {
  const [urlValue, setUrlValue] = useViewState(key, fallback, true);
  const [draft, setDraft] = useState(urlValue);
  const written = useRef(urlValue);
  useEffect(() => {
    // Writing "" deletes the key, which reads back as the fallback.
    const echo = written.current === "" ? fallback : written.current;
    if (urlValue === echo) return;
    written.current = urlValue;
    setDraft(urlValue);
  }, [urlValue, fallback]);
  useEffect(() => {
    if (draft === written.current) return;
    const timer = setTimeout(() => {
      written.current = draft;
      setUrlValue(draft);
    }, delayMs);
    return () => clearTimeout(timer);
  }, [draft, delayMs, setUrlValue]);
  const setValue = useCallback(
    (value: string, immediate = false) => {
      if (immediate) {
        written.current = value;
        setUrlValue(value);
      }
      setDraft(value);
    },
    [setUrlValue],
  );
  return [draft, setValue];
}
