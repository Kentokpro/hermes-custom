/* Authenticated web conversation. The server snapshot is the source of truth. */
"use strict";

const mobileMenu = document.querySelector("[data-mobile-menu]");

if (mobileMenu) {
  const summary = mobileMenu.querySelector("summary");

  document.addEventListener("keydown", (event) => {
    if (event.key === "Escape" && mobileMenu.open) {
      mobileMenu.open = false;
      summary.focus();
    }
  });

  document.addEventListener("click", (event) => {
    if (mobileMenu.open && !mobileMenu.contains(event.target)) {
      mobileMenu.open = false;
    }
  });
}

const WORKSPACE_SPEECH_MODELS = Object.freeze([
  "elevenlabs/eleven-flash-v2.5",
  "elevenlabs/eleven-v4-turbo",
  "microsoft/mai-voice-2.1-flash",
  "qwen/qwen-audio-3.1-tts-flash",
  "google/gemini-3.8-flash-lite-tts",
  "fish-audio/s2.1-pro",
  "deepgram/flux-tts",
  "elevenlabs/eleven-turbo-v2.5",
  "elevenlabs/eleven-v3",
  "elevenlabs/eleven-v3-conversational",
  "elevenlabs/eleven-v4",
  "fish-audio/s2-pro",
  "fish-audio/s2.1-pro-free:free",
  "google/gemini-2.5-flash-tts",
  "google/gemini-2.5-pro-tts",
  "google/gemini-3.1-flash-tts-preview",
  "google/gemini-3.8-flash-tts",
  "heygen/heygen-voice-1",
  "heygen/heygen-voice-1-turbo",
  "heygen/heygen-voice-1-turbo:free",
  "microsoft/mai-voice-2.1",
  "minimax/speech-2.8-hd",
  "minimax/speech-2.8-turbo",
  "mistralai/voxtral-mini-tts-3-0",
  "speechify/simba-3.5",
  "x-ai/grok-voice-tts-1.0",
  "assemblyai/assemblyai-tts-1-1",
  "bytedance-seed/seed-tts-3-0",
  "elevenlabs/eleven-multilingual-v2",
  "fish-audio/drama-3",
  "fish-audio/s3-pro:free",
  "qwen/qwen-audio-3.0-tts-flash",
  "qwen/qwen-audio-3.0-tts-plus",
  "qwen/qwen-audio-3.1-tts-plus",
  "qwen/qwen3-tts-1.7b",
]);
const WORKSPACE_SPEECH_UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

// A document handles one selected chat. Normal links give each tab its own
// history, restore on refresh, and invoke the existing pagehide voice cleanup.
const chatScope = document.body?.dataset?.workspaceSession || "";
const chatPrefix = "workspace-chat:" + chatScope + ":";
function readChatState(key) {
  try { return chatScope ? window.sessionStorage.getItem(chatPrefix + key) : null; }
  catch { return null; }
}
function writeChatState(key, value) {
  try {
    if (!chatScope) return false;
    if (value === null) window.sessionStorage.removeItem(chatPrefix + key);
    else window.sessionStorage.setItem(chatPrefix + key, value);
    return true;
  } catch { return false; }
}
function forgetChatState() {
  if (!chatScope) return;
  try {
    const keys = Object.keys(window.sessionStorage).filter(key => key.startsWith(chatPrefix));
    for (const key of keys) window.sessionStorage.removeItem(key);
  } catch { /* Storage is optional for online operations. */ }
}
const explicitChat = chatScope ? new URLSearchParams(window.location.search).get("conversation_id") : null;
let documentChat = explicitChat || readChatState("selected");
if (!WORKSPACE_SPEECH_UUID.test(documentChat)) documentChat = null;
function chatPath(path, id = documentChat) {
  if (!chatScope || !WORKSPACE_SPEECH_UUID.test(id)) return path;
  const [base, fragment] = path.split("#");
  return base + (base.includes("?") ? "&" : "?") + "conversation_id=" + encodeURIComponent(id)
    + (fragment ? "#" + fragment : "");
}
function selectDocumentChat(id) {
  if (!chatScope || !WORKSPACE_SPEECH_UUID.test(id)) return;
  const first = !documentChat;
  documentChat = id;
  writeChatState("selected", id);
  for (const link of document.querySelectorAll('a[href="/chat"],a[href="/"]')) {
    link.setAttribute("href", chatPath(link.getAttribute("href"), id));
  }
  if (first) document.dispatchEvent(new Event("workspace-chat-selected"));
}
if (documentChat) selectDocumentChat(documentChat);

function setupConversationMenu() {
  if (!chatScope) return;
  const groups = [...document.querySelectorAll("[data-conversation-nav]")];
  const csrf = document.querySelector('.return-form input[name="csrf"]')?.value;
  if (!groups.length || !csrf) return;
  const api = "/api/workspace/conversations";
  let rows = [], cursor = null, loading = false, writing = false, denied = false;
  let editor = null, epoch = 0, pageCount = 1, createId = readChatState("create");
  let signature = "";
  let bookmark = null;
  try { bookmark = JSON.parse(readChatState("list-position")); } catch { /* Start at the most recent chat. */ }
  if (bookmark?.id === documentChat && Number.isSafeInteger(bookmark.pages) && bookmark.pages > 0) {
    pageCount = bookmark.pages;
  } else { bookmark = null; }
  const full = document.body.classList.contains("page-chat");
  function info(message) {
    for (const group of groups) group.querySelector("[data-list-feedback]").textContent = message;
  }
  function isRow(item) {
    return item && WORKSPACE_SPEECH_UUID.test(item.conversation_id) && typeof item.title === "string"
      && Number.isSafeInteger(item.version) && item.version >= 0;
  }
  function publishSelectedTitle() {
    const selected = rows.find(row => row.conversation_id === documentChat);
    if (selected) document.dispatchEvent(new CustomEvent("workspace-chat-title-updated", {detail:selected}));
  }
  function clearAccess() {
    if (denied) return;
    denied = true; ++epoch; rows = []; cursor = null; editor = null; forgetChatState();
    paint(); info("Доступ к чатам закрыт. Войдите снова.");
    for (const group of groups) group.querySelector("[data-new-chat]").disabled = true;
  }
  async function request(url, method = "GET", data = null) {
    const controller = new AbortController();
    const timer = window.setTimeout(() => controller.abort(), 15000);
    try {
      const options = {method, signal: controller.signal, credentials: "same-origin", cache: "no-store",
        redirect: "error", headers: {Accept: "application/json"}};
      if (data) {
        options.headers["Content-Type"] = "application/json";
        options.body = JSON.stringify({...data, csrf});
      }
      const result = await fetch(url, options);
      if (result.status === 401 || result.status === 403) {
        clearAccess(); document.dispatchEvent(new Event("workspace-chat-access-denied"));
        throw new Error("Сессия истекла. Войдите снова.");
      }
      const body = await result.json();
      return {code: result.status, ok: result.ok, body};
    } finally { window.clearTimeout(timer); }
  }
  function button(label, symbol, className) {
    const el = document.createElement("button");
    el.type = "button"; el.className = className; el.title = label;
    el.setAttribute("aria-label", label); el.textContent = symbol;
    return el;
  }
  function edit(group, item) {
    if (writing) return;
    editor = {group, id: item.conversation_id, title: item.title, originalTitle: item.title, version: item.version, requestId: null};
    paint();
    const field = group.querySelector("[data-chat-title]");
    field.focus(); field.select();
  }
  async function save(group) {
    if (!editor || writing || denied) return;
    const draft = editor, field = group.querySelector("[data-chat-title]");
    const title = field.value.trim();
    if (!title || [...title].length > 100) {
      info(title ? "Название может содержать до 100 символов." : "Введите название чата.");
      field.focus(); return;
    }
    if (draft.title !== title || !draft.requestId) draft.requestId = window.crypto.randomUUID();
    draft.title = title; writing = true; field.readOnly = true;
    try {
      const res = await request(api + "/" + draft.id, "PATCH",
        {request_id: draft.requestId, title, version: draft.version, expected_title: draft.originalTitle});
      if (res.code === 409) {
        await load(false, true);
        let latest = rows.find(row => row.conversation_id === draft.id);
        if (isRow(res.body?.conversation)) latest = res.body.conversation;
        if (latest) { draft.version = latest.version; draft.originalTitle = latest.title; }
        draft.requestId = null;
        info("Название изменилось. Текущее: «" + (latest?.title || "неизвестно") + "». Ваш вариант сохранён в поле.");
        field.focus(); return;
      }
      if (!res.ok || !isRow(res.body?.conversation)) throw new Error("rename");
      rows = rows.map(row => row.conversation_id === draft.id ? res.body.conversation : row);
      document.dispatchEvent(new CustomEvent("workspace-chat-title-updated", {detail:res.body.conversation}));
      editor = null; paint(); info("Название сохранено.");
      group.querySelector('[data-edit-id="' + draft.id + '"]')?.focus();
      await load();
    } catch { if (!denied) info("Сохранение не подтверждено. Повторите сохранение для этого же изменения."); }
    finally { writing = false; field.readOnly = false; }
  }
  async function hide(group, item) {
    if (writing || denied) return;
    const title = item.title || "Новый чат";
    if (!window.confirm("Убрать чат «" + title + "» из списка Workspace?\n\nИстория Hermes и сообщения сохранятся. Чат исчезнет из общего списка управляющих.")) return;
    writing = true;
    for (const g of groups) g.querySelectorAll("[data-chat-hide]").forEach(el => { el.disabled = true; });
    try {
      const requestId = window.crypto.randomUUID();
      const res = await request(api + "/" + item.conversation_id, "DELETE", {request_id:requestId});
      if (!res.ok || res.body?.hidden !== true || res.body?.conversation_id !== item.conversation_id) throw new Error("hide");
      rows = rows.filter(row => row.conversation_id !== item.conversation_id);
      if (documentChat === item.conversation_id) info("Чат скрыт из списка. Открытая история Hermes сохранена.");
      else info("Чат убран из общего списка. История Hermes сохранена.");
      paint(); await load();
    } catch { if (!denied) info("Не удалось подтвердить удаление из списка. История не удалялась; обновите список перед повтором."); }
    finally { writing = false; }
  }
  function paint() {
    for (const group of groups) {
      const list = group.querySelector("[data-chat-list]");
      const scroll = group.querySelector("[data-chat-scroll]");
      const top = scroll.scrollTop;
      const focus = list.contains(document.activeElement) ? document.activeElement?.dataset : null;
      list.replaceChildren();
      for (const item of rows) {
        const row = document.createElement("li"); row.className = "conversation-row";
        if (editor?.group === group && editor.id === item.conversation_id) {
          const field = document.createElement("input");
          field.type = "text"; field.dataset.chatTitle = ""; field.value = editor.title;
          field.maxLength = 200; field.setAttribute("aria-label", "Название чата");
          const okay = button("Сохранить название", "✓", "conversation-save");
          const cancel = button("Отменить переименование", "×", "conversation-cancel");
          okay.addEventListener("click", () => save(group));
          const stopEdit = () => {
            if (writing) return;
            editor = null; paint(); info("");
            group.querySelector('[data-edit-id="' + item.conversation_id + '"]')?.focus();
          };
          cancel.addEventListener("click", stopEdit);
          field.addEventListener("keydown", event => {
            if (event.isComposing) return;
            if (event.key === "Enter") { event.preventDefault(); save(group); }
            if (event.key === "Escape") { event.preventDefault(); stopEdit(); }
          });
          row.append(field, okay, cancel);
        } else {
          const link = document.createElement("a");
          link.href = chatPath("/chat", item.conversation_id);
          link.textContent = link.title = item.title || "Новый чат";
          link.dataset.openId = item.conversation_id;
          link.addEventListener("click", event => {
            if (event.ctrlKey || event.shiftKey || event.metaKey || event.altKey) return;
            writeChatState("list-position", JSON.stringify({id:item.conversation_id, pages:pageCount,
              top:scroll.scrollTop, mobile:group.classList.contains("conversation-nav-mobile")}));
          });
          if (item.conversation_id === documentChat) link.setAttribute("aria-current", "true");
          const change = button("Переименовать «" + link.textContent + "»", "✎", "conversation-edit");
          change.dataset.editId = item.conversation_id;
          change.addEventListener("click", () => edit(group, item));
          const remove = button("Убрать «" + link.textContent + "» из списка", "", "conversation-delete");
          const bin = document.createElementNS("http://www.w3.org/2000/svg", "svg");
          bin.setAttribute("viewBox", "0 0 24 24"); bin.setAttribute("aria-hidden", "true");
          bin.setAttribute("focusable", "false");
          const binPath = document.createElementNS("http://www.w3.org/2000/svg", "path");
          binPath.setAttribute("d", "M4 7h16M9 7V4h6v3m3 0-1 13H7L6 7m4 4v5m4-5v5");
          binPath.setAttribute("fill", "none"); binPath.setAttribute("stroke", "currentColor");
          binPath.setAttribute("stroke-width", "1.8"); binPath.setAttribute("stroke-linecap", "round");
          binPath.setAttribute("stroke-linejoin", "round"); bin.append(binPath); remove.append(bin);
          remove.dataset.chatHide = item.conversation_id;
          remove.addEventListener("click", () => hide(group, item));
          row.append(link, change, remove);
        }
        list.append(row);
      }
      group.querySelector("[data-more-chats]").hidden = !cursor;
      const restore = bookmark && rows.some(row => row.conversation_id === bookmark.id)
        && bookmark.mobile === group.classList.contains("conversation-nav-mobile");
      scroll.scrollTop = restore ? bookmark.top : top;
      if (restore) { bookmark = null; writeChatState("list-position", null); }
      if (focus?.editId) list.querySelector('[data-edit-id="' + focus.editId + '"]')?.focus({preventScroll:true});
      if (focus?.openId) list.querySelector('[data-open-id="' + focus.openId + '"]')?.focus({preventScroll:true});
    }
  }
  async function load(append = false, duringEdit = false) {
    if (denied || loading || (editor && !duringEdit) || (append && !cursor)) return;
    loading = true;
    const ticket = epoch;
    try {
      let next = append ? cursor : null, result = append ? [...rows] : [];
      const pages = append ? 1 : pageCount, seen = new Set();
      for (let i = 0; i < pages; i++) {
        const res = await request(api + (next ? "?cursor=" + encodeURIComponent(next) : ""));
        if (ticket !== epoch || denied) return;
        if (!res.ok || !Array.isArray(res.body?.items) || !res.body.items.every(isRow)) throw new Error("list");
        result.push(...res.body.items);
        next = res.body.next_cursor || null;
        if (!next) break;
        if (typeof next !== "string" || seen.has(next)) throw new Error("cursor");
        seen.add(next);
      }
      rows = [...new Map(result.map(item => [item.conversation_id, item])).values()]; cursor = next;
      publishSelectedTitle();
      if (append) pageCount++;
      const nextSignature = JSON.stringify([rows, cursor, documentChat]);
      if (!editor && nextSignature !== signature) { paint(); signature = nextSignature; }
      if (!editor && rows.length) info("");
      if (!rows.length && !editor) info("Бесед пока нет.");
    } catch { if (!denied && !editor) info("Не удалось обновить список. Откройте его ещё раз."); }
    finally { loading = false; }
  }
  async function create() {
    if (writing || denied) return;
    writing = true;
    for (const g of groups) g.querySelector("[data-new-chat]").disabled = true;
    try {
      if (!WORKSPACE_SPEECH_UUID.test(createId)) createId = window.crypto.randomUUID();
      writeChatState("create", createId);
      const res = await request(api, "POST", {request_id: createId});
      if (!res.ok || !isRow(res.body?.conversation)) throw new Error("create");
      createId = null; writeChatState("create", null);
      window.location.assign(chatPath("/chat", res.body.conversation.conversation_id));
    } catch { if (!denied) info("Создание не подтверждено. Нажмите «New чат» ещё раз, чтобы сверить результат."); }
    finally { writing = false; for (const g of groups) g.querySelector("[data-new-chat]").disabled = denied; }
  }
  function setOpen(group, open) {
    group.dataset.open = String(open);
    group.querySelector("[data-chat-list-toggle]").setAttribute("aria-expanded", String(open));
    group.querySelector(".conversation-inner").inert = !open;
    if (open) load();
  }
  for (const group of groups) {
    const toggle = group.querySelector("[data-chat-list-toggle]");
    toggle.addEventListener("click", event => {
      if (!full || event.ctrlKey || event.shiftKey || event.metaKey || event.altKey) return;
      event.preventDefault(); setOpen(group, group.dataset.open !== "true");
    });
    group.querySelector("[data-new-chat]").addEventListener("click", create);
    group.querySelector("[data-more-chats]").addEventListener("click", () => load(true));
    group.querySelector("[data-chat-scroll]").addEventListener("scroll", event => {
      const el = event.currentTarget;
      if (el.scrollTop > 0 && el.scrollTop + el.clientHeight >= el.scrollHeight - 8) load(true);
    });
    setOpen(group, group.dataset.open === "true");
  }
  document.querySelector('.mobile-nav a[href^="/chat"]')?.addEventListener("click", event => {
    const mobile = groups.find(group => group.classList.contains("conversation-nav-mobile"));
    if (!full || !mobile || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
    event.preventDefault(); setOpen(mobile, mobile.dataset.open !== "true");
    mobile.scrollIntoView({block:"start"}); mobile.querySelector("[data-chat-list-toggle]").focus({preventScroll:true});
  });
  const review = () => {
    if (!document.hidden && groups.some(g => g.dataset.open === "true" && g.getClientRects().length)) load();
  };
  document.addEventListener("workspace-chat-selected", () => { if (!editor) paint(); });
  document.addEventListener("workspace-chat-access-denied", clearAccess);
  window.addEventListener("focus", review);
  let poll = window.setInterval(review, 12000);
  window.addEventListener("pagehide", () => { window.clearInterval(poll); ++epoch; });
  window.addEventListener("pageshow", e => {
    if (e.persisted) { poll = window.setInterval(review, 12000); review(); }
  });
}
setupConversationMenu();

function validSpeechCatalog(value) {
  return value && WORKSPACE_SPEECH_UUID.test(value.conversation_id)
    && value.language === "ru" && typeof value.enabled === "boolean"
    && WORKSPACE_SPEECH_MODELS.includes(value.model_id) && Array.isArray(value.models)
    && value.models.length === WORKSPACE_SPEECH_MODELS.length
    && new Set(value.models.map(m => m?.id)).size === WORKSPACE_SPEECH_MODELS.length
    && value.models.every(m => m && WORKSPACE_SPEECH_MODELS.includes(m.id) && m.language === "ru"
      && typeof m.label === "string" && m.label.trim() && m.label.length <= 256
      && typeof m.price_label === "string" && m.price_label.trim() && m.price_label.length <= 1024);
}

// This HTTP lane is separate from the recording/request controller. Aborting
// speech must never abort an upload, transcription or accepted chat request.
async function workspaceSpeechHTTP(path, payload, signal, keepalive = false) {
  const controller = new window.AbortController();
  const abort = () => controller.abort();
  if (signal?.aborted) controller.abort();
  signal?.addEventListener("abort", abort, {once: true});
  const timer = window.setTimeout(abort, 15000);
  try {
    const options = {method: payload === undefined ? "GET" : "POST", credentials: "same-origin",
      cache: "no-store", redirect: "error", signal: controller.signal, keepalive,
      headers: {Accept: "application/json"}};
    if (payload !== undefined) {
      options.headers["Content-Type"] = "application/json";
      options.body = JSON.stringify(payload);
    }
    const response = await window.fetch(path, options);
    const data = (response.headers.get("content-type") || "").includes("application/json") ? await response.json() : null;
    return {ok: response.ok, status: response.status, data};
  } finally {
    window.clearTimeout(timer);
    signal?.removeEventListener("abort", abort);
  }
}

// A speech attempt contains only identifiers in browser storage. The server owns
// model selection, result text, provider credentials and the durable paid claim.
function createServerSpeech(callbacks) {
  let settings = null, loadedFor = null, loading = null, active = null, generation = 0;
  let catalogGeneration = 0, catalogController = null, revoked = false;
  function forget() {
    revoked = true;
    ++catalogGeneration;
    catalogController?.abort();
    catalogController = loading = settings = loadedFor = null;
    cancel();
  }
  function auth(result) {
    if (result && [401, 403].includes(result.status)) {
      forget();
      callbacks.denied();
      throw new Error("speech_auth");
    }
  }
  function cancelRemote(run) {
    if (run.remoteCancelled) return Promise.resolve();
    if (run.remoteCancellation) return run.remoteCancellation;
    run.remoteCancellation = (async () => {
      // Only cancellation is retried, never paid generation. A cancel can reach
      // the worker just before the original start commits its durable claim.
      while ((run.cancelAttempts || 0) < 3) {
        run.cancelAttempts = (run.cancelAttempts || 0) + 1;
        let result;
        try { result = await workspaceSpeechHTTP(run.path + "/cancel", run.body, undefined, true); }
        catch { /* Reconcile the same cancellation, without touching playback. */ }
        if (result?.ok && result.data?.speech_id === run.speechId && result.data.request_id === run.request
          && ["cancelled", "failed", "expired"].includes(result.data.status)) { run.remoteCancelled = true; return; }
        if (result && !result.ok && result.status !== 404 && result.status < 500) return;
        if (run.cancelAttempts < 3) await new Promise(resolve => window.setTimeout(resolve, 400));
      }
    })().finally(() => { run.remoteCancellation = null; });
    return run.remoteCancellation;
  }
  function stopLocal(run) {
    const sources = new Set(run.previews);
    if (run.source) sources.add(run.source);
    for (const source of sources) {
      source.onended = null;
      try { source.stop(); } catch { /* Already ended. */ }
      source.disconnect();
    }
    run.previews.clear();
    run.source = null;
    if (sources.size) callbacks.ended();
    run.release?.();
  }
  function cancel() {
    ++generation;
    const run = active;
    active = null;
    if (!run) return;
    window.clearTimeout(run.deadlineTimer);
    run.controller.abort();
    stopLocal(run);
    callbacks.idle();
    // Do not share the aborted start/poll signal: revocation must still cancel.
    cancelRemote(run).catch(() => {});
  }
  function current(run) {
    return active === run && generation === run.generation && !run.controller.signal.aborted
      && settings?.enabled && settings.conversation_id === run.conversation
      && callbacks.allowed(run.request, run.conversation) && callbacks.audio() === run.audio && run.audio.state !== "closed";
  }
  function guard(run) {
    if (current(run)) return true;
    if (active === run) cancel();
    return false;
  }
  function pause(run) {
    return new Promise(resolve => {
      const finish = () => { window.clearTimeout(timer); run.controller.signal.removeEventListener("abort", finish); resolve(); };
      const wait = performance.now() - run.began < 3000 ? 140 : 400;
      const timer = window.setTimeout(finish, wait);
      run.controller.signal.addEventListener("abort", finish, {once: true});
      if (run.controller.signal.aborted) finish();
    });
  }
  async function load(conversation, force = false) {
    if (revoked || !WORKSPACE_SPEECH_UUID.test(conversation)) return;
    if (!force && loadedFor === conversation) return loading;
    if (loadedFor !== conversation) { cancel(); settings = null; }
    const n = ++catalogGeneration;
    catalogController?.abort();
    catalogController = new window.AbortController();
    loadedFor = conversation;
    loading = (async () => {
      try {
        const result = await workspaceSpeechHTTP(chatPath("/api/workspace/speech/settings", conversation), undefined, catalogController.signal);
        if (n !== catalogGeneration || revoked) return;
        auth(result);
        if (!result.ok || !validSpeechCatalog(result.data) || result.data.conversation_id !== conversation)
          throw new Error("speech_catalog");
        settings = result.data;
      } catch {
        if (n !== catalogGeneration || revoked) return;
        settings = null;
      }
      if (n !== catalogGeneration || revoked) return;
      if (!settings?.enabled) {
        cancel();
        callbacks.status(settings ? "Серверное озвучивание отключено. Ответы появятся в чате."
          : "Настройки озвучивания недоступны. Проверьте раздел «Настройки». Ответы появятся в чате.");
      }
      callbacks.changed();
    })();
    return loading;
  }
  async function start(conversation, request) {
    if (active?.request === request && active.conversation === conversation) return;
    cancel();
    const audio = callbacks.audio();
    if (revoked || !callbacks.csrf || !settings?.enabled || settings.conversation_id !== conversation || !callbacks.allowed(request, conversation)
      || !audio || (audio.state !== "running" && !callbacks.audioActivated?.()) || audio.state === "closed"
      || !WORKSPACE_SPEECH_UUID.test(request)) return;
    const key = "hermes_ext:speech-attempt:" + conversation + ":" + request;
    let prior, speechId;
    try {
      prior = localStorage.getItem(key);
      speechId = prior || crypto.randomUUID();
      if (!WORKSPACE_SPEECH_UUID.test(speechId)) throw new Error("speech_identity");
      // Persist BEFORE any paid start. A reload or lost ACK can only poll this UUID.
      if (!prior) localStorage.setItem(key, speechId);
    } catch {
      callbacks.status("Не удалось сохранить идентификатор озвучивания в хранилище браузера. Платная генерация не запускалась.");
      return;
    }
    const path = "/api/workspace/requests/" + encodeURIComponent(request) + "/speech";
    const body = {csrf: callbacks.csrf, conversation_id: conversation, speech_id: speechId};
    const run = {conversation, request, speechId, path, body, audio, generation, cursor: 0,
      controller: new window.AbortController(), first: true, source: null, release: null,
      began: performance.now(), previews: new Set(), headEnd: 0, headDuration: 0, audioStage: 0};
    active = run;
    run.deadlineTimer = window.setTimeout(() => {
      if (active !== run) return;
      cancel();
      callbacks.status("Озвучивание заняло слишком много времени и остановлено. Ответ сохранён в чате; автоматический повтор отключён.");
    }, 150000);
    callbacks.pending(request);
    callbacks.status("Готовим озвучивание ответа.");
    const responseValid = result => result?.ok && result.data?.speech_id === speechId
      && result.data.request_id === request && result.data.language === "ru"
      && WORKSPACE_SPEECH_MODELS.includes(result.data.model_id) && Array.isArray(result.data.chunks)
      && ["running", "done", "cancelled", "failed", "uncertain", "expired"].includes(result.data.status)
      && (result.data.error === null || (typeof result.data.error === "string" && result.data.error.length <= 1024))
      && result.data.chunks.length <= 1 && Number.isSafeInteger(result.data.next_cursor)
      && result.data.next_cursor >= run.cursor && (result.data.chunks.length > 0 || result.data.next_cursor === run.cursor)
      && result.data.chunks.every(clip => clip
        && Number.isSafeInteger(clip.index) && clip.index > run.cursor && clip.index === result.data.next_cursor
        && ["audio/mpeg", "audio/wav"].includes(clip.mime) && typeof clip.text === "string"
        && typeof clip.audio === "string" && clip.audio.length >= 4 && clip.audio.length <= 2796204
        && clip.audio.length % 4 === 0 && /^[A-Za-z0-9+/]*={0,2}$/.test(clip.audio));
    function sliceForPlayback(buffer, from, duration) {
      // Keep only unheard decoded samples in scheduled nodes. Successive
      // cumulative encoded prefixes do not multiply the queued PCM memory.
      if (!from || typeof audio.createBuffer !== "function" || typeof buffer.getChannelData !== "function")
        return {buffer, offset: from};
      const start = Math.round(from * buffer.sampleRate);
      const count = Math.min(buffer.length - start, Math.round(duration * buffer.sampleRate));
      if (count <= 0) return {buffer, offset: from};
      const tail = audio.createBuffer(buffer.numberOfChannels, count, buffer.sampleRate);
      for (let i = 0; i < buffer.numberOfChannels; i++)
        tail.copyToChannel(buffer.getChannelData(i).subarray(start, start + count), i);
      return {buffer: tail, offset: 0};
    }
    async function playPrefix(clip) {
      const stage = clip?.stage ?? 1, spanMs = clip?.span_ms ?? 800;
      if (clip?.index !== run.cursor + 1 || !Number.isSafeInteger(stage) || stage <= run.audioStage || stage > 64
        || !Number.isSafeInteger(spanMs) || spanMs < 350 || spanMs > 2160000
        || !["audio/wav", "audio/mpeg"].includes(clip.mime) || typeof clip.text !== "string"
        || typeof clip.audio !== "string" || clip.audio.length > 2796204 || clip.audio.length % 4 !== 0
        || !/^[A-Za-z0-9+/]+={0,2}$/.test(clip.audio)) return;
      run.audioStage = stage;
      let buffer;
      try {
        const bytes = Uint8Array.from(atob(clip.audio), value => value.charCodeAt(0));
        buffer = await audio.decodeAudioData(bytes.buffer);
      } catch {
        // Some browser decoders require the entire container. The original
        // paid request continues and its complete clip remains available.
        return;
      }
      if (!guard(run) || !Number.isFinite(audio.currentTime) || !Number.isFinite(buffer.duration)
        || !Number.isFinite(buffer.sampleRate) || buffer.sampleRate <= 0 || buffer.duration < 0.35) return;
      // Leave the last MPEG frames for the complete decode. Preserve the
      // original sampling rate and resume at the exact AudioContext sample.
      const previous = run.headDuration;
      const end = Math.floor((Math.min(buffer.duration, spanMs / 1000) - 0.08) * buffer.sampleRate) / buffer.sampleRate;
      if (end <= previous) return;
      const duration = end - previous;
      const source = audio.createBufferSource();
      const range = sliceForPlayback(buffer, previous, duration);
      source.buffer = range.buffer;
      source.connect(audio.destination);
      const start = Math.max(audio.currentTime, run.headEnd);
      run.headEnd = start + duration;
      run.headDuration = end;
      run.previews.add(source);
      run.source = source;
      source.onended = () => {
        source.onended = null;
        source.disconnect();
        run.previews.delete(source);
        if (run.source === source) { run.source = null; callbacks.ended(); }
      };
      source.start(start, range.offset, duration);
      callbacks.playing(source, clip, run.first, run.model, {start, offset: previous, duration, full: null});
      run.first = false;
    }
    try {
      let result = null, initialAck = false;
      if (!prior) {
        try { result = await workspaceSpeechHTTP(path, body, run.controller.signal); } catch { /* Reconcile the same paid claim. */ }
        if (!guard(run)) { await cancelRemote(run); return; }
        auth(result);
        initialAck = true;
        if (result?.data?.error?.code === "speech_answer_language") throw new Error("speech_answer_language");
        if (!responseValid(result)) {
          result = null;
          callbacks.status("Подтверждение озвучивания не получено. Проверяем тот же идентификатор; повтор не выполняется.");
        }
      }
      while (guard(run)) {
        if (!result) result = await workspaceSpeechHTTP(path + "?conversation_id=" + encodeURIComponent(conversation)
          + "&speech_id=" + encodeURIComponent(speechId) + "&after=" + run.cursor
          + "&audio_after=" + run.audioStage, undefined, run.controller.signal);
        if (!guard(run)) return;
        auth(result);
        const data = result.data;
        if (!responseValid(result)) throw new Error("speech_response");
        if (run.model && data.model_id !== run.model) throw new Error("speech_response");
        run.model = data.model_id;
        if (!["running", "done"].includes(data.status)) throw new Error("speech_" + data.status);
        if (!data.chunks.length && data.prefix && data.status === "running") {
          await playPrefix(data.prefix);
          if (!guard(run)) return;
        }
        for (const clip of data.chunks) {
          const bytes = Uint8Array.from(atob(clip.audio), c => c.charCodeAt(0));
          if (bytes.byteLength > 2 * 1024 * 1024) throw new Error("speech_response");
          const buffer = await audio.decodeAudioData(bytes.buffer);
          if (!guard(run)) return;
          const source = audio.createBufferSource();
          const range = sliceForPlayback(buffer, run.headDuration, buffer.duration - run.headDuration);
          source.buffer = range.buffer;
          source.connect(audio.destination);
          run.source = source;
          await new Promise(resolve => {
            run.release = resolve;
            source.onended = () => {
              if (!guard(run) || run.source !== source) return;
              source.onended = null;
              source.disconnect();
              run.source = run.release = null;
              callbacks.ended();
              resolve();
            };
            const start = Math.max(audio.currentTime || 0, run.headEnd);
            if (run.headDuration) {
              source.start(start, range.offset);
            } else {
              source.start();
            }
            callbacks.playing(source, clip, run.first, run.model, {start, offset: run.headDuration,
              duration: buffer.duration - run.headDuration, full: buffer.duration});
            run.first = false;
          });
          if (!guard(run)) return;
          run.headDuration = run.headEnd = run.audioStage = 0;
        }
        run.cursor = data.next_cursor;
        if (data.status === "done" && data.chunks.length === 0) break;
        // The start acknowledgement reports the claim. Reading immediately
        // once avoids waiting an entire poll interval for an already-ready clip.
        if (!data.chunks.length && !initialAck) await pause(run);
        initialAck = false;
        result = null;
      }
      if (guard(run)) callbacks.status("Озвучивание завершено.");
    } catch (error) {
      if (!guard(run)) return;
      if (!["speech_uncertain", "speech_expired", "speech_failed", "speech_cancelled"].includes(error.message)) cancel();
      callbacks.status(error.message === "speech_answer_language" ? "Ответ сохранён в чате. Озвучивание остановлено, поскольку язык ответа не подтверждён."
        : error.message === "speech_uncertain" ? "Исход озвучивания неизвестен. Автоматический платный повтор отключён. Ответ сохранён в чате."
        : error.message === "speech_expired" ? "Аудио этой попытки больше недоступно. Автоматический платный повтор отключён. Ответ сохранён в чате."
        : "Озвучивание недоступно. Ответ сохранён в чате; автоматический повтор отключён.");
    }
    finally {
      window.clearTimeout(run.deadlineTimer);
      if (active === run) { active = null; run.controller.abort(); stopLocal(run); callbacks.idle(); }
    }
  }
  return {load, settings: () => settings, start, cancel, forget};
}

// Display state for this tab only. The canonical history and its source links
// are always restored on completion, interruption, timeout, navigation or error.
function createSpeechCaptions(redraw) {
  let active = null, deadline = null, released = null;
  function finish(request) {
    if (!active || (request && request !== active.request)) return;
    released = active.request;
    active = null;
    window.clearTimeout(deadline);
    redraw(released);
  }
  function wait(request, firstMessage) {
    if (active?.request === request || released === request) return;
    finish();
    active = {request, firstMessage, shown: "", completed: "", index: 0, part: "", count: 0};
    // Bound the race between an early snapshot and its submit acknowledgement.
    // A confirmed attempt has a separate deadline, revoked on every exit.
    deadline = window.setTimeout(() => finish(request), 10000);
    redraw(request);
  }
  function confirmed(request) {
    if (active?.request === request) window.clearTimeout(deadline);
  }
  function progress(request, clip, seconds, duration) {
    if (!active || active.request !== request || clip.index < active.index) return;
    window.clearTimeout(deadline);
    if (clip.index !== active.index) {
      if (active.part) active.completed += active.part + " ";
      active.part = clip.text;
      active.index = clip.index;
      active.count = 0;
    }
    // A streaming prefix does not yet know the final clip duration. Limit its
    // lead, then align with actual decoded duration as soon as it is available.
    const len = active.part.length;
    const count = duration > 0 ? Math.ceil(len * Math.min(1, seconds / duration))
      : Math.min(Math.max(1, len - 1), Math.ceil(seconds * 13));
    active.count = Math.max(active.count, Math.min(len, Math.max(1, count)));
    const shown = active.completed + active.part.slice(0, active.count);
    if (shown !== active.shown) { active.shown = shown; redraw(request); }
  }
  function textFor(message) {
    if (!active || message.request_id !== active.request || message.author !== "hermes" ||
        !["result", "message"].includes(message.kind)) return message.text;
    return message.id === active.firstMessage ? active.shown : "";
  }
  return {wait, confirmed, progress, finish, textFor};
}

function setupSpeechSettings(root) {
  if (!root) return;
  const select = root.querySelector("[data-speech-model]");
  const reload = root.querySelector("[data-speech-reload]");
  const status = root.querySelector("[data-speech-status]");
  const csrf = root.querySelector("[data-speech-csrf]").value;
  let saved = null, busy = false, denied = false, stopped = false, generation = 0, controller = null;
  function controls() {
    select.disabled = busy || denied || stopped || !csrf || !saved?.enabled;
    reload.disabled = busy || denied || stopped;
  }
  function install(value) {
    saved = value;
    select.replaceChildren(...value.models.map((model, index) => {
      const option = document.createElement("option");
      option.value = model.id;
      option.textContent = (index + 1) + ". " + model.label + " — " + model.price_label;
      return option;
    }));
    select.value = value.model_id;
  }
  function auth(result) {
    if ([401, 403].includes(result.status)) {
      denied = true;
      throw new Error("speech_auth");
    }
  }
  async function read(signal) {
    const result = await workspaceSpeechHTTP(chatPath("/api/workspace/speech/settings"), undefined, signal);
    if (signal.aborted) throw new Error("speech_stale");
    auth(result);
    if (!result.ok || !validSpeechCatalog(result.data) || (documentChat && result.data.conversation_id !== documentChat)) throw new Error("speech_catalog");
    return result.data;
  }
  function failure() {
    status.textContent = denied ? "Сессия истекла или доступ закрыт. Войдите в пространство снова."
      : "Не удалось подтвердить настройки озвучивания. Проверьте доступ и повторите проверку.";
  }
  async function load() {
    if (busy || denied || stopped) return;
    const n = ++generation;
    controller = new window.AbortController();
    busy = true;
    controls();
    status.textContent = "Загружаем настройки…";
    try {
      const value = await read(controller.signal);
      if (n !== generation || stopped) return;
      install(value);
      status.textContent = !csrf ? "Доступ к сохранению не подтверждён. Войдите снова."
        : value.enabled ? "Показан текущий сохранённый выбор. Язык: русский."
        : "Озвучивание отключено администратором. Показан сохранённый выбор.";
    } catch {
      if (n === generation && !stopped) { saved = null; failure(); }
    } finally { if (n === generation) { busy = false; controller = null; controls(); } }
  }
  async function saveChoice() {
    if (busy || denied || stopped || !saved?.enabled || !csrf) return;
    const conversation = saved.conversation_id, chosen = select.value, n = ++generation;
    if (!saved.models.some(m => m.id === chosen) || chosen === saved.model_id) {
      controls();
      return;
    }
    controller = new window.AbortController();
    busy = true;
    controls();
    status.textContent = "Сохраняем выбор…";
    try {
      try {
        const result = await workspaceSpeechHTTP("/api/workspace/speech/settings",
          {csrf, conversation_id: conversation, model_id: chosen}, controller.signal);
        if (n !== generation || stopped) return;
        auth(result);
      } catch (error) { if (denied || n !== generation || stopped) throw error; }
      if (n !== generation || stopped) return;
      // A lost write ACK is read back, never automatically POSTed again.
      const value = await read(controller.signal);
      if (n !== generation || stopped) return;
      install(value);
      status.textContent = !value.enabled ? "Озвучивание отключено администратором. Показан сохранённый выбор."
        : value.conversation_id === conversation && value.model_id === chosen ? "Выбор применён автоматически. Язык: только русский."
        : "Выбор не подтверждён или изменился. Показаны текущие серверные настройки.";
    } catch {
      if (n === generation && !stopped) { saved = null; failure(); }
    } finally { if (n === generation) { busy = false; controller = null; controls(); } }
  }
  select.addEventListener("change", () => {
    if (select.disabled || busy || denied || stopped || !saved?.enabled || !csrf) {
      controls();
      return;
    }
    if (!saved.models.some(m => m.id === select.value)) {
      install(saved);
      controls();
      return;
    }
    if (select.value === saved.model_id) {
      controls();
      return;
    }
    // A model change is a save action: commit once, then verify by reading the
    // server's persisted value. A lost acknowledgement is never re-POSTed.
    saveChoice();
  });
  reload.addEventListener("click", load);
  window.addEventListener("pagehide", () => { stopped = true; ++generation; controller?.abort(); busy = false; controls(); });
  window.addEventListener("pageshow", event => { if (event.persisted && !denied) { stopped = false; load(); } });
  load();
}

// WebCrypto digests small blobs directly. Larger blobs use the same SHA-256
// compression function incrementally so the browser never buffers an entire upload.
async function workspaceFileSha256(file, progress = () => {}) {
  const blockBytes = 2 * 1024 * 1024;
  const hex = bytes => Array.from(bytes, value => value.toString(16).padStart(2, "0")).join("");
  if (file.size <= blockBytes) {
    return hex(new Uint8Array(await window.crypto.subtle.digest("SHA-256", await file.arrayBuffer())));
  }
  const state = new Uint32Array([0x6a09e667,0xbb67ae85,0x3c6ef372,0xa54ff53a,
    0x510e527f,0x9b05688c,0x1f83d9ab,0x5be0cd19]);
  const constants = new Uint32Array([
    0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,
    0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,
    0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,
    0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,
    0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,
    0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,
    0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,
    0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2,
  ]);
  const words = new Uint32Array(64);
  const rotate = (value, bits) => (value >>> bits) | (value << (32 - bits));
  function compress(view, offset) {
    for (let n = 0; n < 16; n++) words[n] = view.getUint32(offset + n * 4);
    for (let n = 16; n < 64; n++) {
      const x = words[n - 15], y = words[n - 2];
      const s0 = rotate(x, 7) ^ rotate(x, 18) ^ (x >>> 3);
      const s1 = rotate(y, 17) ^ rotate(y, 19) ^ (y >>> 10);
      words[n] = words[n - 16] + s0 + words[n - 7] + s1;
    }
    let [a,b,c,d,e,f,g,h] = state;
    for (let n = 0; n < 64; n++) {
      const choose = (e & f) ^ (~e & g);
      const majority = (a & b) ^ (a & c) ^ (b & c);
      const t1 = h + (rotate(e, 6) ^ rotate(e, 11) ^ rotate(e, 25)) + choose + constants[n] + words[n];
      const t2 = (rotate(a, 2) ^ rotate(a, 13) ^ rotate(a, 22)) + majority;
      h=g; g=f; f=e; e=(d+t1)>>>0; d=c; c=b; b=a; a=(t1+t2)>>>0;
    }
    state[0]+=a; state[1]+=b; state[2]+=c; state[3]+=d;
    state[4]+=e; state[5]+=f; state[6]+=g; state[7]+=h;
  }
  let tail = new Uint8Array(0);
  for (let offset = 0; offset < file.size; offset += blockBytes) {
    const bytes = new Uint8Array(await file.slice(offset, offset + blockBytes).arrayBuffer());
    const full = bytes.length - (bytes.length % 64), view = new DataView(bytes.buffer);
    for (let pos = 0; pos < full; pos += 64) compress(view, pos);
    tail = bytes.slice(full);
    progress(offset + bytes.length);
  }
  const padding = new Uint8Array(tail.length < 56 ? 64 : 128);
  padding.set(tail);
  padding[tail.length] = 0x80;
  const finalView = new DataView(padding.buffer);
  finalView.setBigUint64(padding.length - 8, BigInt(file.size) * 8n);
  for (let pos = 0; pos < padding.length; pos += 64) compress(finalView, pos);
  return Array.from(state, word => word.toString(16).padStart(8, "0")).join("");
}

// Settings has no connected-chat element, so it must boot outside the chat IIFE.
setupSpeechSettings(document.querySelector("[data-speech-settings]"));

(() => {
  const root = document.querySelector('[data-chat-connected="true"]');
  if (!root) return;

  const input = root.querySelector("[data-chat-input]");
  const attach = root.querySelector('[data-chat-operation="attach"]');
  const fileInput = root.querySelector("[data-chat-file-input]");
  const fileList = root.querySelector("[data-chat-file-list]");
  const fileStatus = root.querySelector("[data-chat-file-status]");
  const send = root.querySelector('[data-chat-operation="send"]');
  const cancel = root.querySelector('[data-chat-operation="cancel"]');
  const retry = root.querySelector("[data-chat-retry]");
  const csrf = root.querySelector("[data-chat-csrf]").value;
  const history = root.querySelector("[data-chat-history]");
  const requests = root.querySelector("[data-chat-requests]");
  const requestSlot = requests.querySelector("[data-request-slot]");
  const requestPicker = requests.querySelector("[data-request-picker]");
  const requestSelect = requests.querySelector("[data-request-select]");
  let inspectedId = window.location.hash.startsWith("#request-") ? window.location.hash.slice(9) : "";
  const feedback = root.querySelector("[data-chat-feedback]");
  const chatTitle = root.querySelector("[data-chat-title]");
  document.addEventListener("workspace-chat-title-updated", event => {
    const row = event.detail;
    if (row && row.conversation_id === documentChat && typeof row.title === "string") {
      text(chatTitle, row.title);
      root.dataset.chatTitleEvent = row.title;
    }
  });
  const stateLabel = root.querySelector("[data-chat-status-label]");
  const requestNote = root.querySelector("[data-chat-request]");
  const olderButton = root.querySelector("[data-chat-older]");
  const olderNote = root.querySelector("[data-chat-older-note]");
  const profileSelect = root.querySelector("[data-model-profile]");
  const effortSelect = root.querySelector("[data-model-effort]");
  const choiceStatus = root.querySelector("[data-model-status]");
  const MAX_TEXT_BYTES = 128 * 1024;
  const MAX_CLARIFICATION_BYTES = 32 * 1024;
  const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
  const statusLabels = Object.freeze({
    accepted: "Принято · квитанция сохранена", queued: "В очереди",
    running: "Hermes выполняет", clarification: "Нужно уточнение",
    decision: "Нужно решение", cancelling: "Останавливаем", cancelled: "Отменено",
    result: "Ответ сохранён", error: "Ошибка обращения", checking: "Проверяем результат",
  });
  const terminal = new Set(["result", "error", "cancelled"]);
  const publicationStates = new Set(["pending", "published", "withheld"]);
  const publicationReasons = new Set(["admission_revoked", "admission_unavailable", "permit_changed"]);
  const authors = Object.freeze({user: "Управляющий", hermes: "Hermes", system: "Состояние обращения"});
  const kinds = Object.freeze({
    message: "", clarification: "Уточнение", decision: "Запрос решения",
    error: "Ошибка", result: "Ответ",
  });
  const messageViews = new Map();
  const requestViews = new Map();
  const questionDrafts = new Map();
  const draftFiles = new Map();
  const actionBusy = new Set();
  let snapshot = null;
  let latestSnapshot = null;
  let olderPages = [];
  let olderCursor = null;
  let loadingOlder = false;
  let snapshotFresh = false;
  let pending = null;
  let posting = false;
  let uploadingFiles = false;
  let savingChoice = false;
  let choiceDraft = null;
  let catalog = [];
  let loadingCatalog = false;
  let refreshing = null;
  let stream = null;
  let cursor = 0;
  let reconnectTimer = null;
  let eventTimer = null;
  let stopped = false;
  let denied = false;
  let checkedAt = null;
  const voice = setupOneOffVoice(root, input, csrf, http, accessDenied,
    () => admitted() && !stopped && snapshot.capabilities.voice ? snapshot.conversation_id : null);
  const captions = createSpeechCaptions(request => {
    const sticky = history.scrollHeight - history.scrollTop - history.clientHeight < 72;
    for (const view of messageViews.values()) {
      if (view.message?.request_id === request) text(view.body, captions.textFor(view.message));
    }
    if (sticky) history.scrollTop = history.scrollHeight;
  });
  const live = setupVoiceConversation(root, csrf, http, accessDenied, refreshSnapshot,
    () => admitted() && !stopped && snapshot.capabilities.voice ? snapshot : null,
    () => !savingChoice && !choiceDraft && profileSelect.value !== "!previous" && voice.available(),
    (item) => voice.previewDraft(item), captions);

  function node(tag, className = "", text = "") {
    const element = document.createElement(tag);
    if (className) element.className = className;
    element.textContent = text;
    return element;
  }

  function text(element, value) {
    if (element.textContent !== value) element.textContent = value;
  }

  function record(value) {
    return value !== null && typeof value === "object" && !Array.isArray(value);
  }

  const effortNames = {minimal: "Минимальный", low: "Низкий", medium: "Средний", high: "Высокий",
    xhigh: "Очень высокий", max: "Максимальный", none: "Без рассуждений", off: "Отключён"};

  async function loadModelCatalog() {
    if (loadingCatalog || stopped || denied || !snapshotFresh) return;
    loadingCatalog = true;
    try {
      const response = await http(chatPath("/api/workspace/model-catalog"));
      if ([401, 403].includes(response.status)) { accessDenied(); return; }
      if (!response.ok || !Array.isArray(response.data?.model_catalog)) throw new Error("catalog_unavailable");
      if (stopped || denied) return;
      catalog = response.data.model_catalog.filter((p) => record(p)
        && typeof p.profile === "string" && p.profile && typeof p.label === "string"
        && Array.isArray(p.efforts) && p.efforts.includes(p.default_effort)
        && p.efforts.every((e) => e === null || (typeof e === "string" && e)));
    } catch {
      catalog = [];
    } finally {
      loadingCatalog = false;
      if (!savingChoice) renderModelChoice();
      controls();
    }
  }

  function selectOptions(select, options, value) {
    const signature = JSON.stringify(options);
    if (select.dataset.options !== signature) {
      select.replaceChildren(...options.map(([id, label]) => {
        const option = node("option", "", label);
        option.value = id;
        return option;
      }));
      select.dataset.options = signature;
    }
    if (select.value !== value) select.value = value;
  }

  function savedChoice(source) {
    return {value: source?.model_choice ?? null, modelId: source?.selected_model_id ?? null};
  }

  function sameChoice(a, b) {
    return a.value?.profile === b.value?.profile && a.value?.effort === b.value?.effort && a.modelId === b.modelId;
  }

  function renderModelChoice() {
    const {value, modelId} = choiceDraft || savedChoice(snapshot);
    const profile = catalog.find((p) => p.profile === value?.profile);
    const stale = Boolean(value && (!profile || !profile.efforts.includes(value.effort) || modelId !== profile.model));
    const options = [["", "Как в Hermes"], ...catalog.map((p) => [p.profile, p.label])];
    if (stale) options.push(["!previous", modelId || value.profile]);
    selectOptions(profileSelect, options, stale ? "!previous" : value?.profile || "");
    if (stale) profileSelect.selectedOptions[0].disabled = true;
    const levels = stale ? [value.effort] : profile?.efforts || [null];
    selectOptions(effortSelect, levels.map((e) => {
      if (e === null) return ["", value ? "Не настраивается" : "Как в Hermes"];
      const label = effortNames[e] || e;
      return [e, e === profile?.default_effort ? label + " · рекомендован" : label];
    }), value?.effort ?? "");
    if (stale || !catalog.length) {
      text(choiceStatus, catalog.length ? "Параметры модели изменились. Выберите модель снова."
        : (value ? "Список недоступен. Можно вернуться к настройкам Hermes." : "Список моделей недоступен."));
    } else if (choiceStatus.dataset.unavailable === "true") text(choiceStatus, "");
    choiceStatus.dataset.unavailable = String(stale || !catalog.length);
  }

  function editChoice(changedProfile) {
    if (savingChoice || posting || pending || denied || !snapshotFresh) return;
    const profile = catalog.find((p) => p.profile === profileSelect.value);
    if (!profile && profileSelect.value) { renderModelChoice(); return; }
    const next = {value: profile ? {profile: profile.profile,
      effort: changedProfile ? profile.default_effort : (effortSelect.value || null)} : null,
      modelId: profile?.model ?? null};
    choiceDraft = sameChoice(next, savedChoice(snapshot)) ? null : next;
    text(choiceStatus, "");
    renderModelChoice();
    controls();
    if (choiceDraft) saveModelChoice();
  }

  async function saveModelChoice() {
    if (!choiceDraft || savingChoice || denied || !snapshotFresh || profileSelect.value === "!previous") return;
    const chosen = choiceDraft;
    savingChoice = true;
    controls();
    text(choiceStatus, "Сохраняем выбор…");
    let confirmed = false;
    let error = "";
    try {
      const conversation = snapshot.conversation_id;
      const response = await http("/api/workspace/model-choice", {
        conversation_id: conversation, model_choice: chosen.value, expected_model_id: chosen.modelId, csrf,
      });
      if ([401, 403].includes(response.status)) { accessDenied(); return; }
      confirmed = response.ok && response.data?.conversation_id === conversation && sameChoice(chosen, savedChoice(response.data));
      if (!confirmed) error = safeFailure(response, "Не удалось подтвердить выбор.");
    } catch {
      error = "Подтверждение не получено.";
    } finally {
      // Read again after the write because an earlier poll may have seen the previous setting.
      if (refreshing) await refreshing;
      if (!denied && !stopped) await refreshSnapshot();
      savingChoice = false;
      // Display the server's last confirmed choice. A subsequent selection starts a new save.
      choiceDraft = null;
      if (!confirmed && !denied && !stopped) await loadModelCatalog();
      renderModelChoice();
      if (!denied && !stopped && profileSelect.value !== "!previous") {
        if (!snapshotFresh) text(choiceStatus, "Проверьте состояние связи перед отправкой.");
        else if (sameChoice(chosen, savedChoice(snapshot))) text(choiceStatus, "Выбор применён для следующих сообщений.");
        else text(choiceStatus, confirmed ? "Выбор изменился. Показаны текущие настройки." : error);
      }
      controls();
    }
  }

  function validReceipt(value) {
    return (typeof value === "string" && value.length > 0)
      || (record(value) && Object.keys(value).length > 0);
  }

  function validSnapshot(value) {
    if (!record(value) || !UUID.test(value.conversation_id)
      || typeof value.conversation_title !== "string" || !value.conversation_title
      || !Number.isSafeInteger(value.conversation_title_version) || value.conversation_title_version < 0
      || value.source !== "workspace_web" || !Array.isArray(value.messages)
      || !Array.isArray(value.requests) || !record(value.admission)
      || typeof value.admission.allowed !== "boolean" || !record(value.capabilities)
      || typeof value.capabilities.text !== "boolean"
      || typeof value.capabilities.attachments !== "boolean"
      || !Array.isArray(value.attachments) || !Array.isArray(value.pending_uploads)
      || !["ready", "truncated", "unavailable"].includes(value.attachments_state)
      || (value.model_choice !== undefined && value.model_choice !== null && (!record(value.model_choice)
        || typeof value.model_choice.profile !== "string"
        || !(value.model_choice.effort === null || typeof value.model_choice.effort === "string")))
      || (value.selected_model_id !== undefined && value.selected_model_id !== null && typeof value.selected_model_id !== "string")
      || (value.history_available !== undefined && typeof value.history_available !== "boolean")
      || (value.projection_revision !== undefined
        && (!Number.isSafeInteger(value.projection_revision) || value.projection_revision < 0))
      || typeof value.has_older !== "boolean"
      || (value.has_older ? !UUID.test(value.older_cursor) : value.older_cursor !== null)
      || !Number.isSafeInteger(value.last_event_id) || value.last_event_id < 0) return false;
    for (const pendingFile of value.pending_uploads) {
      if (!record(pendingFile) || !UUID.test(pendingFile.upload_id) || typeof pendingFile.filename !== "string"
        || !Number.isSafeInteger(pendingFile.size_bytes) || pendingFile.size_bytes < 0
        || !Number.isSafeInteger(pendingFile.received_bytes) || pendingFile.received_bytes < 0
        || !["uploading", "finalizing", "failed"].includes(pendingFile.state)) return false;
    }
    for (const file of value.attachments) {
      if (!record(file) || !UUID.test(file.occurrence_id) || typeof file.filename !== "string"
        || typeof file.mime_type !== "string" || !Number.isSafeInteger(file.size_bytes) || file.size_bytes < 0
        || !(file.sha256 === null || typeof file.sha256 === "string")
        || typeof file.source_status !== "string" || !(file.actor_id === null || typeof file.actor_id === "string")) return false;
    }
    const messageIds = new Set();
    for (const message of value.messages) {
      if (!record(message) || !["string", "number"].includes(typeof message.id)
        || !String(message.id) || !Object.hasOwn(authors, message.author)
        || !Object.hasOwn(kinds, message.kind) || typeof message.text !== "string"
        || messageIds.has(String(message.id))) return false;
      if (message.attachments !== undefined && (message.author !== "user" || !Array.isArray(message.attachments)
        || message.attachments.length > 100 || !message.attachments.every(file => record(file)
          && UUID.test(file.occurrence_id) && typeof file.filename === "string"))) return false;
      messageIds.add(String(message.id));
    }
    const requestIds = new Set();
    for (const request of value.requests) {
      if (!record(request) || !UUID.test(request.request_id)
        || !Object.hasOwn(statusLabels, request.status) || !validReceipt(request.receipt)
        || (request.client_request_id !== undefined && !UUID.test(request.client_request_id))
        || (request.partial_text !== undefined && typeof request.partial_text !== "string")
        || (value.projection_revision !== undefined && !publicationStates.has(request.publication_state))
        || (request.publication_reason !== undefined && request.publication_reason !== null
          && !publicationReasons.has(request.publication_reason))
        || (request.publication_state === "withheld"
          && (Boolean(request.partial_text) || request.question !== null))
        || requestIds.has(request.request_id)) return false;
      requestIds.add(request.request_id);
      if (request.question !== null && request.question !== undefined) {
        const question = request.question;
        if (!record(question) || !UUID.test(question.id)
          || !["clarification", "decision"].includes(question.kind)
          || typeof question.text !== "string") return false;
      }
    }
    return true;
  }

  function say(message, kind = "info") {
    // Normal operation stays visually quiet. Only errors interrupt the user;
    // the notice is explicitly dismissible and never triggers a retry itself.
    if (!message) {
      feedback.replaceChildren();
      delete feedback.dataset.kind;
      delete feedback.dataset.message;
      return;
    }
    if (kind !== "error") return;
    if (feedback.dataset.message === message && feedback.dataset.kind === "error") return;
    const copy = node("span", "chat-feedback-message", message);
    const close = node("button", "chat-feedback-close", "×");
    close.type = "button";
    close.setAttribute("aria-label", "Закрыть уведомление");
    close.dataset.chatFeedbackClose = "";
    close.title = "Закрыть уведомление";
    close.addEventListener("click", () => {
      feedback.replaceChildren();
      delete feedback.dataset.kind;
      delete feedback.dataset.message;
    });
    feedback.replaceChildren(copy, close);
    feedback.dataset.kind = "error";
    feedback.dataset.message = message;
  }

  function timeLabel(value) {
    const time = typeof value === "string" ? Date.parse(value) : NaN;
    if (!Number.isFinite(time)) return "Время не указано";
    return new Intl.DateTimeFormat("ru-RU", {
      day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit",
    }).format(time);
  }

  function formatFileSize(value) {
    if (!Number.isSafeInteger(value) || value < 0) return "Размер не указан";
    if (value < 1024) return `${value} Б`;
    if (value < 1024 * 1024) return `${(value / 1024).toFixed(1)} КБ`;
    if (value < 1024 * 1024 * 1024) return `${(value / (1024 * 1024)).toFixed(1)} МБ`;
    return `${(value / (1024 * 1024 * 1024)).toFixed(2)} ГБ`;
  }

  function renderFileList(data) {
    if (!fileList || !fileStatus) return;
    fileList.replaceChildren();
    const files = new Map((data.attachments || []).map(file => [file.occurrence_id, file]));
    // Selected references can fall outside the newest catalogue page.
    for (const [id, file] of draftFiles) {
      if (!files.has(id)) files.set(id, file);
    }
    for (const file of files.values()) {
      const item = node("li", "attachment");
      item.append(node("span", "attachment-icon", "📎"));
      const details = node("span", "attachment-details");
      const speechStatus = {stt_pending: "ожидает расшифровки", stt_no_audio: "звуковая дорожка отсутствует",
        transcribed_original_removed: "расшифровка сохранена, временный оригинал удалён"}[file.source_status];
      details.append(node("strong", "", file.filename),
        node("small", "", [formatFileSize(file.size_bytes), file.mime_type || "тип не определён", speechStatus]
          .filter(Boolean).join(" · ")));
      item.append(details);
      const selected = draftFiles.has(file.occurrence_id);
      const action = node("button", "button", selected ? "Убрать из сообщения" : "Прикрепить");
      action.type = "button";
      action.disabled = !admitted() || posting || Boolean(pending);
      action.addEventListener("click", () => {
        if (!admitted() || posting || pending) return;
        if (draftFiles.has(file.occurrence_id)) draftFiles.delete(file.occurrence_id);
        else draftFiles.set(file.occurrence_id, file);
        persistDraft();
        renderFileList(snapshot);
        controls();
      });
      item.append(action);
      fileList.append(item);
    }
    for (const pendingFile of data.pending_uploads || []) {
      const item = node("li", "attachment pending-attachment");
      item.append(node("span", "attachment-icon", "◷"));
      const details = node("span", "attachment-details");
      const progress = pendingFile.size_bytes ? Math.min(100, Math.round(100 * pendingFile.received_bytes / pendingFile.size_bytes)) : 0;
      const stateLabel = pendingFile.state === "failed" ? "ошибка" : pendingFile.state === "finalizing" ? "проверка оригинала" : `загрузка ${progress}%`;
      const resumeHint = pendingFile.state === "uploading" && !uploadingFiles ? " · Выберите исходный файл, чтобы продолжить." : "";
      details.append(node("strong", "", pendingFile.filename),
        node("small", "", `${stateLabel} · ${formatFileSize(pendingFile.received_bytes)} из ${formatFileSize(pendingFile.size_bytes)}${resumeHint}`));
      item.append(details);
      fileList.append(item);
    }
    fileList.hidden = !files.size && !(data.pending_uploads || []).length;
    fileStatus.hidden = true;
    if (data.attachments_state === "unavailable") {
      fileStatus.hidden = false;
      text(fileStatus, "Каталог файлов временно недоступен. Существующие вложения не считаются потерянными.");
    } else if (data.attachments_state === "truncated") {
      fileStatus.hidden = false;
      text(fileStatus, "Показана последняя часть списка. Остальные файлы доступны через поиск каталога.");
    }
  }

  function bytesToBase64(bytes) {
    let binary = "";
    for (let offset = 0; offset < bytes.length; offset += 0x8000) {
      binary += String.fromCharCode(...bytes.subarray(offset, offset + 0x8000));
    }
    return window.btoa(binary);
  }

  async function uploadOne(file, conversationId) {
    if (!window.crypto || typeof window.crypto.randomUUID !== "function") throw new Error("secure_id_unavailable");
    if (!Number.isSafeInteger(file.size) || file.size < 0) throw new Error("invalid_file_size");
    const modified = Number.isSafeInteger(file.lastModified) ? file.lastModified : 0;
    const sha256 = await workspaceFileSha256(file, count => {
      text(fileStatus, `Проверка ${file.name}: ${formatFileSize(count)} из ${formatFileSize(file.size)}`);
      fileStatus.hidden = false;
    });
    const resumeKey = `upload:${conversationId}:${sha256}:${file.name}:${modified}`;
    let uploadId = readChatState(resumeKey);
    if (!uploadId) {
      const match = (snapshot.pending_uploads || []).find(item => item.filename === file.name
        && item.size_bytes === file.size && item.last_modified_ms === modified
        && item.sha256 === sha256 && item.state !== "failed");
      uploadId = match?.upload_id || window.crypto.randomUUID();
      writeChatState(resumeKey, uploadId);
    }
    let begin = await http("/api/workspace/files", {
      action: "begin", conversation_id: conversationId, upload_id: uploadId,
      filename: file.name, mime_type: file.type || "application/octet-stream", size_bytes: file.size,
      last_modified_ms: modified, sha256, csrf,
    });
    if (!begin.ok) throw new Error(safeFailure(begin, "Не удалось начать загрузку."));
    if (begin.data?.status === "registered") {
      writeChatState(resumeKey, null);
      return begin.data;
    }
    if (begin.data?.status === "failed") {
      uploadId = window.crypto.randomUUID();
      writeChatState(resumeKey, uploadId);
      begin = await http("/api/workspace/files", {
        action: "begin", conversation_id: conversationId, upload_id: uploadId,
        filename: file.name, mime_type: file.type || "application/octet-stream", size_bytes: file.size,
        last_modified_ms: modified, sha256, csrf,
      });
      if (!begin.ok) throw new Error(safeFailure(begin, "Не удалось начать новую загрузку."));
    }
    async function finishUpload() {
      const base = {conversation_id: conversationId, upload_id: uploadId, csrf};
      let finishCount = 0, startFinish = begin.data?.status !== "finalizing";
      let lastFailure = {};
      while (!stopped && !denied && snapshot?.conversation_id === conversationId) {
        if (startFinish) {
          finishCount++;
          try {
            const result = await http("/api/workspace/files", {...base, action: "finish"});
            if (result.ok && result.data?.status === "registered") return result.data;
            lastFailure = result;
          } catch { /* The same server-side finalizer may still be running. */ }
          startFinish = false;
        }
        const status = await http("/api/workspace/files", {...base, action: "status"});
        if (status.ok && status.data?.status === "registered") return status.data;
        if (!status.ok || !["uploading", "finalizing"].includes(status.data?.status)) break;
        if (status.data.status === "uploading" || status.data.finalizer_active !== true) {
          if (finishCount >= 2) break;
          startFinish = true;
        } else {
          text(fileStatus, `Проверяется оригинал ${file.name}…`);
          fileStatus.hidden = false;
          await new Promise(resolve => window.setTimeout(resolve, 1500));
        }
      }
      throw new Error(safeFailure(lastFailure, "Квитанция пока не получена. Выберите тот же файл для продолжения."));
    }
    if (begin.data?.status === "finalizing") {
      const receipt = await finishUpload();
      writeChatState(resumeKey, null);
      return receipt;
    }
    const chunkSize = 128 * 1024;
    let offset = Number(begin.data?.received_bytes || 0);
    while (offset < file.size) {
      const chunk = new Uint8Array(await file.slice(offset, Math.min(file.size, offset + chunkSize)).arrayBuffer());
      const requestOffset = offset;
      const payload = {action:"chunk", conversation_id:conversationId, upload_id:uploadId,
        offset:requestOffset, data:bytesToBase64(chunk), csrf};
      let result;
      try {
        result = await http("/api/workspace/files", payload);
      } catch {
        const status = await http("/api/workspace/files", {
          action:"status", conversation_id:conversationId, upload_id:uploadId, csrf,
        });
        if (!status.ok || !Number.isSafeInteger(status.data?.received_bytes)) throw new Error("upload_state_unknown");
        if (status.data.received_bytes >= requestOffset + chunk.length) {
          offset = status.data.received_bytes;
          continue;
        }
        if (status.data.received_bytes !== requestOffset) throw new Error("upload_offset_conflict");
        result = await http("/api/workspace/files", payload);
      }
      if (!result.ok || !Number.isSafeInteger(result.data?.received_bytes)) {
        const status = await http("/api/workspace/files", {
          action:"status", conversation_id:conversationId, upload_id:uploadId, csrf,
        });
        if (status.ok && status.data?.received_bytes >= requestOffset + chunk.length) {
          offset = status.data.received_bytes;
          continue;
        }
        throw new Error(safeFailure(result, "Не удалось сохранить часть файла."));
      }
      offset = result.data.received_bytes;
      text(fileStatus, `Загрузка ${file.name}: ${formatFileSize(offset)} из ${formatFileSize(file.size)}`);
      fileStatus.hidden = false;
    }
    const receipt = await finishUpload();
    writeChatState(resumeKey, null);
    return receipt;
  }

  async function uploadFiles(files) {
    if (uploadingFiles || !admitted() || !snapshot?.capabilities?.attachments) return;
    const conversationId = snapshot.conversation_id;
    uploadingFiles = true;
    controls();
    const failures = [];
    try {
      for (const file of files) {
        try {
          text(fileStatus, `Подготовка ${file.name}…`);
          fileStatus.hidden = false;
          const receipt = await uploadOne(file, conversationId);
          if (!UUID.test(receipt.occurrence_id)) throw new Error("Сервер не подтвердил ID вложения.");
          draftFiles.set(receipt.occurrence_id, {occurrence_id: receipt.occurrence_id, filename: file.name,
            mime_type: receipt.mime_type || "", size_bytes: file.size});
          persistDraft();
        } catch (error) {
          failures.push(`${file.name}: ${error?.message || "ошибка загрузки"}`);
        }
      }
      await refreshSnapshot();
      if (failures.length) {
        text(fileStatus, `Не удалось загрузить ${failures.length} из ${files.length} файлов. ${failures.join("; ")}`);
        fileStatus.hidden = false;
      } else {
        text(fileStatus, `Загружено файлов: ${files.length}. Оригиналы зарегистрированы в общем каталоге HermesExt.`);
        fileStatus.hidden = false;
      }
    } finally {
      uploadingFiles = false;
      if (fileInput) fileInput.value = "";
      controls();
    }
  }

  function admitted() {
    return !denied && snapshotFresh && snapshot !== null
      && snapshot.admission.allowed && snapshot.capabilities.text && Boolean(csrf);
  }

  function lastActive() {
    if (!snapshot) return null;
    return snapshot.requests.filter((item) => !terminal.has(item.status))
      .sort((a, b) => String(b.created_at).localeCompare(String(a.created_at)))[0] || null;
  }

  function controls() {
    voice.render();
    live.render();
    const oversized = new window.TextEncoder().encode(input.value).length > MAX_TEXT_BYTES;
    input.disabled = denied || !snapshot;
    input.readOnly = posting || Boolean(pending);
    send.disabled = !admitted() || savingChoice || Boolean(choiceDraft) || (catalog.length && profileSelect.value === "!previous") || posting || Boolean(pending)
      || uploadingFiles || (!input.value.trim() && !draftFiles.size) || oversized;
    if (attach) attach.disabled = !admitted() || !snapshot?.capabilities?.attachments || uploadingFiles || posting || Boolean(pending);
    if (fileInput) fileInput.disabled = !admitted() || !snapshot?.capabilities?.attachments || uploadingFiles || posting || Boolean(pending);
    send.setAttribute("aria-label", "Отправить сообщение Hermes");
    send.querySelector("span").textContent = posting ? "Отправляем…" : "Отправить";
    retry.hidden = !pending || posting;
    retry.disabled = !pending || posting || !admitted();
    profileSelect.disabled = denied || !snapshotFresh || !csrf || savingChoice || posting || Boolean(pending)
      || (!catalog.length && !snapshot?.model_choice);
    effortSelect.disabled = profileSelect.disabled || effortSelect.options.length < 2;
    effortSelect.title = catalog.length && !profileSelect.value ? "Чтобы задать уровень, сначала выберите модель." : "";
    olderButton.hidden = !olderCursor;
    olderButton.disabled = denied || !snapshotFresh || loadingOlder || !olderCursor;
    const active = lastActive();
    cancel.disabled = denied || posting || Boolean(pending) || !snapshotFresh || !active
      || active.status === "cancelling" || actionBusy.has(active.request_id);
    cancel.setAttribute("aria-label", "Отменить последнее незавершённое обращение");
    for (const [id, view] of requestViews) {
      view.stop.disabled = denied || !snapshotFresh || view.element.dataset.status === "cancelling" || actionBusy.has(id);
      for (const button of view.questionButtons) button.disabled = denied || !snapshotFresh || actionBusy.has(id);
    }
    if (oversized && !posting && !pending) {
      say("Текст превышает технический предел 128 КиБ UTF-8. Сократите его; ничего не отправлено и не обрезано.", "error");
    }
  }

  async function http(path, payload) {
    if (path === "/api/workspace/chat" || path.startsWith("/api/workspace/chat?before=")) {
      if (!path.includes("conversation_id=")) path = chatPath(path);
    }
    const controller = new window.AbortController();
    const timeout = window.setTimeout(() => controller.abort(), 15000);
    try {
      const options = {
        method: payload === undefined ? "GET" : "POST", credentials: "same-origin",
        cache: "no-store", redirect: "error", signal: controller.signal,
        headers: {Accept: "application/json"},
      };
      if (payload !== undefined) {
        options.headers["Content-Type"] = "application/json";
        options.body = JSON.stringify(payload);
      }
      const response = await window.fetch(path, options);
      let data = null;
      if ((response.headers.get("content-type") || "").includes("application/json")) {
        data = await response.json();
      }
      return {ok: response.ok, status: response.status, data};
    } finally {
      window.clearTimeout(timeout);
    }
  }

  function safeFailure(result, fallback) {
    const body = record(result.data) ? result.data : {};
    const value = typeof body.safe_message === "string" ? body.safe_message
      : (record(body.error) && typeof body.error.safe_message === "string" ? body.error.safe_message : "");
    return value && value.length <= 2048 ? value : fallback;
  }

  function closeStream() {
    if (stream) stream.close();
    stream = null;
    window.clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }

  function accessDenied() {
    if (denied) return;
    denied = true;
    if (chatScope) {
      forgetChatState();
      input.value = "";
      document.dispatchEvent(new Event("workspace-chat-access-denied"));
    }
    live.forget();
    voice.reset();
    snapshotFresh = false;
    snapshot = null;
    latestSnapshot = null;
    catalog = [];
    choiceDraft = null;
    renderModelChoice();
    text(choiceStatus, "");
    olderPages = [];
    olderCursor = null;
    closeStream();
    history.replaceChildren(node("p", "history-notice", "Доступ к истории закрыт. Войдите в пространство снова."));
    requestSlot.replaceChildren();
    requestSelect.replaceChildren();
    requestPicker.hidden = true;
    inspectedId = "";
    requestViews.clear();
    questionDrafts.clear();
    messageViews.clear();
    olderNote.hidden = true;
    text(stateLabel, "Доступ закрыт");
    say("Сессия истекла или доступ отозван. Войдите снова; отправленный ранее запрос не повторяется.", "error");
    const link = node("a", "text-link", "Войти снова");
    link.href = "/auth/start";
    feedback.append(document.createTextNode(" "), link);
    markCollections(false);
    controls();
  }

  function renderHistory(data) {
    const atBottom = history.scrollHeight - history.scrollTop - history.clientHeight < 72;
    const keep = new Set(data.messages.map((message) => String(message.id)));
    const requestAuthors = new Map(data.requests.filter(r => r.author_actor_id).map(r => [r.request_id, r.author_actor_id]));
    for (const [id, view] of messageViews) {
      if (!keep.has(id)) { view.element.remove(); messageViews.delete(id); }
    }
    history.querySelectorAll(".chat-empty").forEach((item) => item.remove());
    if (!data.messages.length) {
      const empty = node("div", "chat-empty");
      empty.append(node("h3", "", data.history_available === false ? "История временно недоступна" : "Здесь начнётся разговор"),
        node("p", "", data.history_available === false ? "Сохранённые ответы сейчас не удалось получить. Это не означает, что история пуста."
          : (data.requests.length ? "Ниже показан последний статус. История появится после её сохранения Hermes."
            : "В проверенной истории пока нет сообщений.")));
      history.append(empty);
    }
    let position = history.firstElementChild;
    for (const message of data.messages) {
      const id = String(message.id);
      let view = messageViews.get(id);
      if (!view) {
        const element = node("article", "chat-message");
        const header = node("header");
        const author = node("strong");
        const kind = node("span", "message-kind");
        const body = node("p");
        const files = node("ul", "message-files");
        files.setAttribute("aria-label", "Вложения сообщения");
        files.hidden = true;
        header.append(author, kind);
        element.append(header, body, files);
        view = {element, author, kind, body, files, attachmentKey: ""};
        messageViews.set(id, view);
      }
      view.element.className = `chat-message from-${message.author} message-${message.kind}`;
      const actualAuthor = message.author_actor_id || requestAuthors.get(message.request_id);
      text(view.author, message.author === "user" && actualAuthor ? String(actualAuthor) : authors[message.author]);
      text(view.kind, kinds[message.kind]);
      view.kind.hidden = !kinds[message.kind];
      view.message = message;
      text(view.body, captions.textFor(message));
      const selected = message.attachments || [];
      const attachmentKey = JSON.stringify([data.conversation_id, selected]);
      if (view.attachmentKey !== attachmentKey) {
        view.files.replaceChildren(...selected.map(file => {
          const item = node("li");
          const link = node("a", "", file.filename);
          link.href = `/api/workspace/files/${encodeURIComponent(file.occurrence_id)}?conversation_id=${encodeURIComponent(data.conversation_id)}`;
          link.target = "_blank";
          link.rel = "noopener noreferrer";
          item.append(link);
          return item;
        }));
        view.files.hidden = !selected.length;
        view.attachmentKey = attachmentKey;
      }
      if (view.element !== position) history.insertBefore(view.element, position);
      position = view.element.nextElementSibling;
    }
    if (atBottom) history.scrollTop = history.scrollHeight;
  }

  function actionButton(label, callback) {
    const button = node("button", "button button-soft", label);
    button.type = "button";
    button.addEventListener("click", callback);
    return button;
  }

  function renderQuestion(view, request) {
    const question = request.question;
    if (!question || !["clarification", "decision"].includes(request.status)) {
      if (view.questionId) questionDrafts.delete(`${request.request_id}:${view.questionId}`);
      if (view.question.contains(document.activeElement)) view.element.focus({preventScroll: true});
      view.question.replaceChildren();
      view.question.hidden = true;
      view.questionId = null;
      view.questionButtons = [];
      return;
    }
    view.question.hidden = false;
    if (view.questionId !== question.id) {
      const restoreQuestionFocus = view.question.contains(document.activeElement);
      if (view.questionId) questionDrafts.delete(`${request.request_id}:${view.questionId}`);
      view.question.replaceChildren();
      view.questionId = question.id;
      const heading = node("h4", "", question.kind === "decision" ? "Нужно ваше разрешение" : "Уточнение к этому обращению");
      const questionText = node("p", "question-text", question.text);
      view.questionText = questionText;
      view.question.append(heading, questionText);
      const actions = node("div", "request-actions");
      view.questionButtons = [];
      if (question.kind === "decision") {
        for (const [label, choice] of [["Разрешить один раз", "approve"], ["Отклонить", "deny"]]) {
          const button = actionButton(label, () => requestAction(request.request_id, "respond", {
            question_id: question.id, choice, text: null,
          }));
          actions.append(button);
          view.questionButtons.push(button);
        }
      } else {
        const label = node("label", "question-label", "Ваше уточнение · до 32 КиБ UTF-8");
        const answer = node("textarea", "question-answer");
        answer.id = `answer-${question.id}`;
        answer.rows = 3;
        const draftKey = `${request.request_id}:${question.id}`;
        answer.value = questionDrafts.get(draftKey) || "";
        answer.addEventListener("input", () => {
          if (answer.value) questionDrafts.set(draftKey, answer.value);
          else questionDrafts.delete(draftKey);
          persistDraft();
        });
        label.htmlFor = answer.id;
        const button = actionButton("Ответить", () => {
          if (!answer.value.trim()) { answer.focus(); return; }
          if (new window.TextEncoder().encode(answer.value).length > MAX_CLARIFICATION_BYTES) {
            say("Уточнение превышает технический предел 32 КиБ UTF-8. Текст сохранён в поле.", "error");
            return;
          }
          requestAction(request.request_id, "respond", {
            question_id: question.id, choice: null, text: answer.value,
          });
        });
        view.question.append(label, answer);
        actions.append(button);
        view.questionButtons.push(button);
      }
      view.question.append(actions);
      if (restoreQuestionFocus) view.question.querySelector("textarea, button").focus({preventScroll: true});
    }
    text(view.questionText, question.text);
    for (const button of view.questionButtons) {
      button.disabled = !snapshotFresh || denied || actionBusy.has(request.request_id);
    }
  }

  function renderRequests(data, preserveEditing = true) {
    // Server pages are ordered by creation. An older request can finish most recently.
    const latest = data.requests.reduce((last, item) => {
      const stamp = item.updated_at || item.created_at || "";
      return !last || stamp >= (last.updated_at || last.created_at || "") ? item : last;
    }, null);
    const focused = document.activeElement.closest(".request-question");
    if (preserveEditing && !inspectedId && focused && requestSlot.contains(focused)) {
      inspectedId = focused.closest("[data-request-id]").dataset.requestId;
    }
    let selected = data.requests.find(item => item.request_id === inspectedId);
    if (selected && terminal.has(selected.status) && window.location.hash !== "#request-" + inspectedId) {
      inspectedId = "";
      selected = null;
    }
    const request = selected || latest;
    const alternatives = data.requests.filter(item =>
      item !== latest && (!terminal.has(item.status) || item === selected));
    const questions = alternatives.filter(item => item.question).length;
    const currentLabel = questions ? `Последний статус · ждут ответа: ${questions}` : "Последний статус";
    const options = [["", currentLabel], ...alternatives.map(item =>
      [item.request_id, statusLabels[item.status] + " · " + item.request_id.slice(0, 8)])];
    const signature = JSON.stringify(options);
    if (requestSelect.dataset.signature !== signature) {
      requestSelect.replaceChildren(...options.map(([value, label]) => new Option(label, value)));
      requestSelect.dataset.signature = signature;
    }
    requestSelect.value = selected && selected !== latest ? selected.request_id : "";
    requestPicker.hidden = alternatives.length === 0;
    for (const [id, view] of requestViews) {
      if (id !== request?.request_id) { view.element.remove(); requestViews.delete(id); }
    }
    if (!request) return;
    let view = requestViews.get(request.request_id);
    if (!view) {
      const element = node("article", "request-card");
      element.tabIndex = -1;
      element.id = `request-${request.request_id}`;
      element.dataset.requestId = request.request_id;
      const header = node("header", "request-card-heading");
      const heading = node("h3", "", `Обращение ${request.request_id.slice(0, 8)}`);
      const status = node("p", "request-status");
      const updated = node("p", "request-updated");
      const detail = node("p", "request-detail");
      const partialLabel = node("p", "partial-label", "Незавершённый фрагмент ответа");
      const partial = node("p", "request-partial");
      const question = node("div", "request-question");
      const stop = actionButton("Отменить обращение", () => requestAction(request.request_id, "cancel"));
      status.setAttribute("role", "status");
      header.append(status, heading, updated);
      element.append(header, detail, partialLabel, partial, question, stop);
      requestSlot.append(element);
      view = {element, status, updated, detail, partial, partialLabel, question, stop,
        questionId: null, questionButtons: []};
      requestViews.set(request.request_id, view);
    }
    view.element.dataset.status = request.status;
    view.element.dataset.publicationState = request.publication_state || "pending";
    text(view.status, request.status === "result" && request.publication_state === "withheld"
      ? "Ответ сохранён · показ приостановлен" : statusLabels[request.status]);
    text(view.updated, timeLabel(request.updated_at || request.created_at));
    let detail = "";
    if (request.status === "result" && request.cancel_requested === true) detail = "Отмена запрошена после сохранения результата.";
    if (request.status === "checking") detail = "Исход пока не подтверждён. Запрос не запускается повторно автоматически.";
    if (request.status === "cancelling") detail = "Останавливаем дальнейшее исполнение. Уже совершённые внешние действия не могут быть обращены этой отменой.";
    if (request.status === "cancelled") detail = "Обращение отменено. Это не отменяет внешние действия, совершённые ранее.";
    if (request.status === "error") {
      const safeMessage = typeof request.safe_message === "string" ? request.safe_message
        : (record(request.error) && typeof request.error.safe_message === "string" ? request.error.safe_message : "");
      detail = safeMessage && safeMessage.length <= 2048 ? safeMessage
        : "Обращение завершилось ошибкой. Автоматического повторного запуска нет.";
    }
    if (request.publication_state === "published" && request.reserve_provider === "openrouter") {
      const reserve = request.status === "result"
        ? "Hermes использовал резерв OpenRouter для этого обращения."
        : "Hermes перешёл на резерв OpenRouter. Обращение завершилось ошибкой.";
      detail = detail ? detail + " " + reserve : reserve;
    }
    if (request.publication_state === "withheld") {
      const reason = request.publication_reason === "admission_unavailable"
        ? "разрешение на выдачу пока нельзя проверить"
        : request.publication_reason === "permit_changed"
          ? "разрешение на выдачу изменилось" : "разрешение на выдачу отозвано";
      detail = request.status === "result"
        ? `Результат сохранён. Показ ответа приостановлен: ${reason}. Повторного исполнения нет.`
        : `${detail ? detail + " " : ""}Показ новых сообщений приостановлен: ${reason}. Сохранённые данные не удалены.`;
    }
    text(view.detail, detail);
    view.detail.hidden = !detail;
    const partial = !live.expectsSpeech?.(request) && request.publication_state !== "withheld" && !terminal.has(request.status)
      && typeof request.partial_text === "string" ? request.partial_text : "";
    text(view.partial, partial);
    view.partial.hidden = !partial;
    view.partialLabel.hidden = !partial;
    view.stop.hidden = terminal.has(request.status);
    view.stop.disabled = denied || !snapshotFresh || request.status === "cancelling" || actionBusy.has(request.request_id);
    renderQuestion(view, request);
  }

  requestSelect.addEventListener("change", () => {
    inspectedId = requestSelect.value;
    if (window.location.hash.startsWith("#request-")) {
      window.history.replaceState(null, "", inspectedId ? "#request-" + inspectedId : "#web-requests");
    }
    if (snapshot) renderRequests(snapshot, false);
  });
  window.addEventListener("hashchange", () => {
    inspectedId = window.location.hash.startsWith("#request-") ? window.location.hash.slice(9) : "";
    if (snapshot) {
      renderRequests(snapshot, false);
      requestViews.get(inspectedId)?.element.scrollIntoView({block: "nearest"});
    }
  });

  function markCollections(stale) {
    document.querySelectorAll("[data-w2-block]").forEach((card) => {
      const state = stale ? "stale" : "error";
      card.dataset.sourceState = state;
      const pill = card.querySelector(".status-pill");
      pill.dataset.state = state;
      text(pill, stale ? "Данные устарели" : "Источник недоступен");
      if (!stale) {
        text(card.querySelector(".source-count"), "—");
        card.querySelector(".source-count").setAttribute("aria-label", "Количество неизвестно");
        const content = card.querySelector(".source-content");
        content.replaceChildren(node("p", "", "Данные веб-обращений не получены. Неизвестно, есть ли новые записи."));
        delete content.dataset.requestSignature;
        text(card.querySelector(".freshness"), "Источник ещё не проверялся");
      }
    });
  }

  function renderCollections(data) {
    const groups = {
      next: ["clarification", "checking", "error"], running: ["running"],
      waiting: ["accepted", "queued", "cancelling"], decision: ["decision"], results: ["result"],
    };
    for (const [key, statuses] of Object.entries(groups)) {
      const card = document.querySelector(`[data-w2-block="${key}"]`);
      if (!card) continue;
      const items = data.requests.filter((request) => statuses.includes(request.status));
      const state = items.length ? "available" : "empty";
      card.dataset.sourceState = state;
      const count = card.querySelector(".source-count");
      text(count, String(items.length));
      count.setAttribute("aria-label", `Веб-обращений в этой выборке: ${items.length}`);
      const content = card.querySelector(".source-content");
      const visible = items.slice(-3).reverse();
      const signature = JSON.stringify(visible.map((item) => [item.request_id, item.status, item.publication_state]));
      const list = node("ul", "work-items");
      for (const request of visible) {
        const item = node("li");
        const link = node("a", "work-item");
        link.href = chatPath(`/chat#request-${request.request_id}`, data.conversation_id);
        const copy = node("span", "work-item-copy");
        copy.append(node("strong", "", request.status === "result" && request.publication_state === "withheld"
          ? "Ответ сохранён · показ приостановлен" : statusLabels[request.status]),
          node("small", "item-state", `Обращение ${request.request_id.slice(0, 8)}`));
        link.append(copy);
        item.append(link);
        list.append(item);
      }
      if (content.dataset.requestSignature !== signature) {
        const focusedLink = content.contains(document.activeElement) ? document.activeElement.getAttribute("href") : null;
        content.replaceChildren(items.length ? list : node("p", "", "В загруженной выборке веб-обращений таких записей нет."));
        content.dataset.requestSignature = signature;
        if (focusedLink) {
          const replacement = [...content.querySelectorAll("a")].find((item) => item.getAttribute("href") === focusedLink);
          (replacement || card.querySelector(".detail-link")).focus({preventScroll: true});
        }
      }
      const pill = card.querySelector(".status-pill");
      pill.dataset.state = state;
      text(pill, "Данные веб-чата");
      text(card.querySelector(".freshness"), `Проверено ${timeLabel(checkedAt)}`);
      card.querySelector(".detail-link").href = chatPath("/chat#web-requests", data.conversation_id);
    }
  }

  function pagingNote(message) {
    text(olderNote, message);
    olderNote.hidden = !message;
  }

  function mergedHistory() {
    const requestMap = new Map();
    const messageMap = new Map();
    let historyAvailable = latestSnapshot.history_available !== false;
    for (const page of [...olderPages, latestSnapshot]) {
      historyAvailable = historyAvailable && page.history_available !== false;
      for (const request of page.requests) requestMap.set(request.request_id, request);
      for (const message of page.messages) messageMap.set(String(message.id), message);
    }
    return {...latestSnapshot, requests: [...requestMap.values()], messages: [...messageMap.values()],
      has_older: Boolean(olderCursor), older_cursor: olderCursor, history_available: historyAvailable};
  }

  function acceptSnapshot(data) {
    if ((documentChat && data.conversation_id !== documentChat) || (snapshot && data.conversation_id !== snapshot.conversation_id)) {
      pending = null;
      input.value = "";
      accessDenied();
      say("Учётная запись или беседа изменилась. Обновите страницу перед продолжением.", "error");
      return;
    }
    if (snapshot && (data.last_event_id < snapshot.last_event_id
      || (data.projection_revision ?? 0) < (snapshot.projection_revision ?? 0))) return;
    if (olderPages.length && latestSnapshot && (data.last_event_id !== latestSnapshot.last_event_id
      || (data.projection_revision ?? 0) !== (latestSnapshot.projection_revision ?? 0))) {
      olderPages = [];
      pagingNote("Есть новые события. Сейчас показаны последние сообщения; предыдущие можно загрузить снова.");
    }
    if (!olderPages.length) olderCursor = data.has_older ? data.older_cursor : null;
    if (choiceDraft && !savingChoice && !sameChoice(savedChoice(latestSnapshot), savedChoice(data))) {
      choiceDraft = null;
      text(choiceStatus, "Настройки беседы изменились. Проверьте текущий выбор.");
    }
    latestSnapshot = data;
    snapshot = mergedHistory();
    if (!savingChoice) renderModelChoice();
    snapshotFresh = true;
    checkedAt = new Date().toISOString();
    cursor = Math.max(cursor, data.last_event_id);
    root.dataset.conversationId = data.conversation_id;
    text(chatTitle, data.conversation_title);
    selectDocumentChat(data.conversation_id);
    restoreDraft(data.conversation_id);
    voice.restore();
    live.observe(data);
    requests.id = "web-requests";
    if (pending) {
      const saved = data.requests.find((item) => item.client_request_id === pending.clientRequestId);
      if (saved) {
        if (input.value === pending.text) input.value = "";
        for (const id of pending.attachmentIds || []) draftFiles.delete(id);
        pending = null;
        persistDraft();
        say("Сервер подтвердил сохранённый запрос. Повторное исполнение не создавалось.", "success");
      }
    }
    renderHistory(snapshot);
    renderRequests(snapshot);
    renderFileList(data);
    renderCollections(data);
    text(stateLabel, data.admission.allowed && data.capabilities.text ? "Текстовый канал доступен" : "Отправка недоступна");
    const paused = {
      hermes_estop_active: "Hermes остановлен. Черновик остаётся на странице.",
      execution_not_authorized: "Приём сообщений в рабочем пространстве выключен.",
    };
    requestNote.hidden = data.admission.allowed;
    if (!data.admission.allowed) {
      text(requestNote, paused[data.admission.reason] || "Не удалось подтвердить доступность Hermes. Черновик остаётся на странице.");
    }
    if (!pending && !(feedback.dataset.bindingNotice && feedback.dataset.bindingNotice === feedback.dataset.message)) say("", "info");
    controls();
  }

  async function loadOlder() {
    if (denied || !snapshotFresh || loadingOlder || !olderCursor || !latestSnapshot) return;
    const requestedCursor = olderCursor;
    const conversation = latestSnapshot.conversation_id;
    const version = latestSnapshot.last_event_id;
    const projectionRevision = latestSnapshot.projection_revision ?? 0;
    loadingOlder = true;
    pagingNote("Загружаем предыдущие сообщения…");
    controls();
    try {
      const result = await http(chatPath(`/api/workspace/chat?before=${requestedCursor}`, conversation));
      if ([401, 403].includes(result.status)) { accessDenied(); return; }
      if (!result.ok || !validSnapshot(result.data)) throw new Error("older_unavailable");
      if (!latestSnapshot || result.data.conversation_id !== conversation
        || latestSnapshot.conversation_id !== conversation) { accessDenied(); return; }
      if (latestSnapshot.last_event_id !== version || result.data.last_event_id !== version
        || (latestSnapshot.projection_revision ?? 0) !== projectionRevision
        || (result.data.projection_revision ?? 0) !== projectionRevision) {
        await refreshSnapshot();
        pagingNote("Состояние беседы обновилось. Показаны последние сообщения; загрузите предыдущие ещё раз.");
        return;
      }
      if (result.data.has_older && result.data.older_cursor === requestedCursor) throw new Error("older_cursor_stalled");
      olderPages.unshift(result.data);
      olderCursor = result.data.has_older ? result.data.older_cursor : null;
      snapshot = mergedHistory();
      renderHistory(snapshot);
      renderRequests(snapshot);
      history.scrollTop = 0;
      pagingNote(olderCursor
        ? "Предыдущие сообщения добавлены выше. При новых событиях будет показан свежий последний фрагмент."
        : "Достигнуто начало доступной истории. При новых событиях будет показан свежий последний фрагмент.");
    } catch {
      pagingNote("Не удалось загрузить предыдущие сообщения. Уже открытая история сохранена; повторите загрузку по кнопке.");
    } finally {
      loadingOlder = false;
      controls();
    }
  }

  function scheduleReconnect() {
    if (stopped || denied || reconnectTimer) return;
    reconnectTimer = window.setTimeout(async () => {
      reconnectTimer = null;
      await refreshSnapshot();
      connectEvents();
    }, 5000);
  }

  function connectEvents() {
    if (stopped || denied || stream || !snapshotFresh) { scheduleReconnect(); return; }
    if (typeof window.EventSource !== "function") { scheduleReconnect(); return; }
    stream = new window.EventSource(chatPath(`/api/workspace/events?after=${cursor}`));
    stream.onmessage = (event) => {
      let value;
      try { value = JSON.parse(event.data); } catch { return; }
      if (!record(value) || !Number.isSafeInteger(value.event_id) || value.event_id <= cursor) return;
      cursor = value.event_id;
      if (value.type !== "snapshot_changed" || eventTimer) return;
      eventTimer = window.setTimeout(() => { eventTimer = null; refreshSnapshot(); }, 150);
    };
    stream.onerror = () => {
      closeStream();
      refreshSnapshot();
      scheduleReconnect();
    };
  }

  function refreshSnapshot() {
    if (stopped || denied) return Promise.resolve(false);
    if (refreshing) return refreshing;
    refreshing = (async () => {
      try {
        const result = await http(chatPath("/api/workspace/chat"));
        if ([401, 403].includes(result.status)) { accessDenied(); return false; }
        if (!result.ok || !validSnapshot(result.data)) throw new Error("snapshot_unavailable");
        acceptSnapshot(result.data);
        return true;
      } catch {
        snapshotFresh = false;
        markCollections(Boolean(snapshot));
        text(stateLabel, "Связь с каналом не подтверждена");
        say(pending
          ? "Подтверждение не получено. Текст остался в поле; запрос автоматически не повторяется. Проверьте состояние или повторите тот же запрос."
          : "Не удалось получить актуальное состояние. Прежняя история может устареть; новые сообщения сейчас не отправляются.", "error");
        scheduleReconnect();
        return false;
      } finally {
        refreshing = null;
        controls();
      }
    })();
    controls();
    return refreshing;
  }

  async function submit(sameRequest = false) {
    if (posting || denied || savingChoice || uploadingFiles) return;
    if (sameRequest) {
      if (!pending) return;
      await refreshSnapshot();
      if (!pending) return;
    } else {
      if (pending || choiceDraft || (catalog.length && profileSelect.value === "!previous") || (!input.value.trim() && !draftFiles.size)) return;
      if (new window.TextEncoder().encode(input.value).length > MAX_TEXT_BYTES) { controls(); return; }
      if (!admitted()) { say("Отправка пока не разрешена. Текст остался в поле.", "error"); return; }
      if (!window.crypto || typeof window.crypto.randomUUID !== "function") {
        say("Браузер не может создать защищённый идентификатор запроса. Ничего не отправлено.", "error");
        return;
      }
      pending = {clientRequestId: voice.claimId(snapshot.requests) || window.crypto.randomUUID(), text: input.value,
        attachmentIds: [...draftFiles.keys()],
        conversationId: snapshot.conversation_id, expectedChoice: snapshot.model_choice,
        expectedModelId: snapshot.selected_model_id};
      persistDraft();
    }
    if (!admitted()) { controls(); return; }
    posting = true;
    text(stateLabel, "Отправляется · квитанция ещё не получена");
    delete feedback.dataset.bindingNotice;
    say("Ожидаем подтверждение сохранения запроса.");
    controls();
    const sent = pending;
    try {
      const result = await http("/api/workspace/requests", {
        conversation_id: sent.conversationId, client_request_id: sent.clientRequestId,
        text: sent.text, attachment_ids: sent.attachmentIds || [], csrf, expected_model_choice: sent.expectedChoice, expected_model_id: sent.expectedModelId,
      });
      if ([401, 403].includes(result.status)) {
        pending = null;
        accessDenied();
        return;
      }
      if (record(result.data) && result.data.accepted === false) {
        pending = null;
        say(safeFailure(result, "Сервер не принял текст. Он остался в поле; можно отправить его после восстановления доступа."), "error");
        if (result.data.error?.code === "binding_unverified") feedback.dataset.bindingNotice = feedback.dataset.message;
        if (["model_choice_changed", "model_choice_unavailable"].includes(result.data.error?.code)) {
          await loadModelCatalog();
        }
      } else if (result.ok && record(result.data) && UUID.test(result.data.request_id)
        && Object.hasOwn(statusLabels, result.data.status) && validReceipt(result.data.receipt)) {
        if (input.value === sent.text) input.value = "";
        for (const id of sent.attachmentIds || []) draftFiles.delete(id);
        pending = null;
        say("", "success");
      } else if ([400, 413, 422].includes(result.status)) {
        pending = null;
        say(safeFailure(result, "Сервер отказал в приёме. Текст остался в поле; успешная отправка не подтверждена."), "error");
      } else {
        say("Квитанция не получена. Текст остался в поле; автоматического повтора не будет. Сначала проверим сохранённое состояние.", "error");
      }
    } catch {
      say("Соединение прервалось до подтверждения. Запрос мог сохраниться; автоматического повтора не будет.", "error");
    } finally {
      posting = false;
      persistDraft();
      controls();
      await refreshSnapshot();
    }
  }

  async function requestAction(id, operation, payload = {}) {
    if (denied || !snapshotFresh || actionBusy.has(id) || !UUID.test(id)) return;
    const current = snapshot.requests.find((request) => request.request_id === id);
    if (!current || terminal.has(current.status)) return;
    if (operation === "respond" && (!current.question || current.question.id !== payload.question_id)) {
      say("Вопрос уже изменился. Проверьте актуальное состояние.", "error");
      await refreshSnapshot();
      return;
    }
    actionBusy.add(id);
    renderRequests(snapshot);
    controls();
    try {
      const result = await http(`/api/workspace/requests/${id}/${operation}`, {...payload, conversation_id: snapshot.conversation_id, csrf});
      if ([401, 403].includes(result.status)) { accessDenied(); return; }
      say(result.ok ? "Сервер получил действие. Проверяем актуальное состояние обращения."
        : safeFailure(result, "Действие не подтверждено. Оно автоматически не повторяется; проверьте состояние."), result.ok ? "info" : "error");
    } catch {
      say("Подтверждение действия потеряно. Автоматического повтора нет; сначала проверяем состояние.", "error");
    } finally {
      actionBusy.delete(id);
      await refreshSnapshot();
      if (snapshot && !denied) renderRequests(snapshot);
      controls();
    }
  }

  // Drafts and unacknowledged IDs belong to this login, tab and chat. An
  // offline retry after navigation uses the original idempotency key.
  let loadedDraft = null;
  function persistDraft() {
    if (!chatScope || !loadedDraft || denied) return true;
    const questions = Object.fromEntries(questionDrafts);
    const value = input.value || pending || questionDrafts.size || draftFiles.size ? JSON.stringify({
      text: input.value, pending, questions, attachments: [...draftFiles.values()].map(file => ({
        occurrence_id: file.occurrence_id, filename: file.filename, mime_type: file.mime_type, size_bytes: file.size_bytes,
      }))
    }) : null;
    return writeChatState("draft:" + loadedDraft, value);
  }
  function restoreDraft(cid) {
    if (!chatScope || loadedDraft === cid) return;
    loadedDraft = cid;
    try {
      const row = JSON.parse(readChatState("draft:" + cid));
      if (!row || typeof row.text !== "string") return;
      input.value = row.text;
      if (Array.isArray(row.attachments)) {
        for (const file of row.attachments) {
          if (file && UUID.test(file.occurrence_id) && typeof file.filename === "string"
            && typeof file.mime_type === "string" && Number.isSafeInteger(file.size_bytes) && file.size_bytes >= 0)
            draftFiles.set(file.occurrence_id, file);
        }
      }
      if (row.pending && row.pending.conversationId === cid && UUID.test(row.pending.clientRequestId)
        && typeof row.pending.text === "string") pending = row.pending;
      if (record(row.questions)) {
        for (const [key, value] of Object.entries(row.questions)) {
          if (typeof value === "string") questionDrafts.set(key, value);
        }
      }
    } catch { /* A damaged local draft cannot authorize or resubmit work. */ }
  }
  input.addEventListener("input", () => { persistDraft(); controls(); });
  document.addEventListener("workspace-chat-access-denied", accessDenied);
  window.addEventListener("beforeunload", e => {
    if (!persistDraft() && (input.value || pending || questionDrafts.size || draftFiles.size)) { e.preventDefault(); e.returnValue = ""; }
  });
  profileSelect.addEventListener("change", () => editChoice(true));
  effortSelect.addEventListener("change", () => editChoice(false));
  input.addEventListener("keydown", (event) => {
    // Some IMEs report 229 on the key that commits the composition.
    if (event.defaultPrevented || event.key !== "Enter" || event.shiftKey || event.altKey
      || event.isComposing || event.keyCode === 229) return;
    event.preventDefault();
    if (!event.repeat) send.click();
  });
  attach?.addEventListener("click", () => {
    if (!uploadingFiles && admitted() && snapshot.capabilities.attachments) fileInput?.click();
  });
  fileInput?.addEventListener("change", () => {
    const selected = Array.from(fileInput.files || []);
    if (selected.length) uploadFiles(selected);
  });
  const compose = root.querySelector("[data-chat-compose]");
  const mayUpload = () => admitted() && snapshot?.capabilities?.attachments && !uploadingFiles && !posting && !pending;
  compose?.addEventListener("dragover", event => {
    if (event.dataTransfer?.types.includes("Files")) {
      event.preventDefault();
      event.dataTransfer.dropEffect = mayUpload() ? "copy" : "none";
    }
  });
  compose?.addEventListener("drop", event => {
    const files = Array.from(event.dataTransfer?.files || []);
    if (!files.length) return;
    event.preventDefault();
    if (mayUpload()) uploadFiles(files);
  });
  compose?.addEventListener("paste", event => {
    const files = Array.from(event.clipboardData?.files || []);
    if (!files.length || !mayUpload()) return;
    if (!event.clipboardData.getData("text/plain")) event.preventDefault();
    uploadFiles(files);
  });
  send.addEventListener("click", () => submit());
  retry.addEventListener("click", () => submit(true));
  olderButton.addEventListener("click", () => loadOlder());
  cancel.addEventListener("click", () => {
    if (posting || pending) return;
    const active = lastActive();
    if (active) requestAction(active.request_id, "cancel");
  });
  window.addEventListener("pagehide", () => {
    persistDraft();
    stopped = true;
    live.stop();
    voice.reset();
    closeStream();
    window.clearTimeout(eventTimer);
    eventTimer = null;
  });
  window.addEventListener("pageshow", (event) => {
    if (!event.persisted || denied) return;
    stopped = false;
    snapshotFresh = false;
    controls();
    refreshSnapshot().then(() => connectEvents());
  });
  window.addEventListener("online", async () => { await refreshSnapshot(); connectEvents(); });
  document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "visible") refreshSnapshot();
  });
  refreshSnapshot().then(() => { loadModelCatalog(); connectEvents(); });
})();

function setupOneOffVoice(root, input, csrf, http, accessDenied, conversation) {
  const panel = root.querySelector("[data-voice-panel]");
  if (!panel) return {render() {}, restore() {}, reset() {}, available() { return false; }, claimId() { return null; }, previewDraft() {}};
  const status = panel.querySelector("[data-voice-status]");
  const save = panel.querySelector("[data-voice-save]");
  const transcribe = panel.querySelector("[data-voice-transcribe]");
  const use = panel.querySelector("[data-voice-use]");
  let pollTimer, draft, local, loadedCid, notice = "", busy = false, loading = false;
  let canTranscribe = false, epoch = 0, inserted = null, archiveSince = 0;
  const preview = panel.querySelector("[data-voice-preview]");
  const download = panel.querySelector("[data-voice-download]");
  const discard = panel.querySelector("[data-voice-discard]");
  let previewUrl = null;
  function dropPreview() {
    preview.pause();
    preview.removeAttribute("src");
    preview.hidden = true;
    download.hidden = true;
    download.removeAttribute("href");
    if (previewUrl) URL.revokeObjectURL(previewUrl);
    previewUrl = null;
  }
  const discardable = state => ["saved", "failed", "uncertain", "empty_transcript", "no_speech"].includes(state);
  discard.addEventListener("click", async () => {
    if (busy) return;
    if (local) {
      local = null;
      dropPreview();
      notice = "Запись отменена.";
      render();
      return;
    }
    const cid = conversation(), generation = epoch;
    if (!cid || !discardable(draft?.status)) return;
    busy = true;
    render();
    try {
      const result = await http("/api/workspace/voice/discard", {csrf, conversation_id: cid,
        recording_id: draft.id, expected_attempt: draft.attempt});
      if (generation !== epoch || conversation() !== cid) return;
      if ([401, 403].includes(result.status)) { accessDenied(); return; }
      notice = result.ok ? "Запись отменена." : "Не удалось подтвердить отмену. Проверьте состояние.";
    } catch { if (generation === epoch) notice = "Состояние отмены уточняется."; }
    finally { if (generation === epoch) { busy = false; render(); restore(true); } }
  });
  function previewDraft(item) {
    dropPreview();
    local = item;
    panel.querySelector("details").open = true;
    previewUrl = URL.createObjectURL(item.blob);
    preview.src = previewUrl;
    preview.hidden = false;
    if (item.oversized) {
      download.href = previewUrl;
      download.download = "Голосовой-фрагмент." + ({"audio/webm":"webm","audio/ogg":"ogg","audio/mp4":"m4a"}[item.type] || "audio");
      download.hidden = false;
    }
    notice = item.oversized ? "Фрагмент превышает предел отправки. Его можно прослушать или скачать на устройство." :
      item.incomplete ? "Достигнут предел длительности или объёма. Вы можете прослушать, сохранить или отменить фрагмент." :
      "Можно прослушать, сохранить или отменить запись.";
    render();
  }
  function reset() {
    epoch++;
    dropPreview();
    clearTimeout(pollTimer);
    local = draft = loadedCid = inserted = null;
    busy = loading = canTranscribe = false;
    notice = "";
    archiveSince = 0;
    panel.hidden = true;
    status.textContent = "";
    render();
  }
  function render() {
    const cid = conversation();
    panel.hidden = !(local || draft || notice);
    const messages = {
      saved: "Запись сохранена. По кнопке «Расшифровать через OpenRouter» аудио будет отправлено на распознавание.",
      running: "Идёт распознавание. Ждём текст…",
      archive_pending: "Речь распознана. Ожидаем сохранения полной расшифровки.",
      no_speech: "В записи не обнаружена речь. Можно отменить сохранённую запись.",
      empty_transcript: "Распознавание вернуло пустой текст. Запись сохранена.",
      ready: "Полная расшифровка сохранена. Её можно вставить и отредактировать.",
      failed: "Распознавание не завершено. Запись сохранена. Повтор может тарифицироваться.",
      uncertain: "Результат предыдущей попытки неизвестен. Запись сохранена. Повтор может тарифицироваться.",
    };
    const blocked = !canTranscribe && ["saved", "failed", "uncertain", "empty_transcript", "no_speech"].includes(draft?.status);
    if (root.dataset.listening === "yes") panel.hidden = true;
    status.textContent = notice || ((messages[draft?.status] || "") + (blocked ? " Отправка записи в OpenRouter сейчас недоступна." : ""));
    save.hidden = !local || local.oversized || busy;
    discard.hidden = busy || (!local && !discardable(draft?.status));
    discard.disabled = !local && !cid;
    save.disabled = !cid || busy;
    transcribe.hidden = !!local || !["saved", "failed", "uncertain", "empty_transcript", "no_speech"].includes(draft?.status);
    transcribe.disabled = busy || !cid || !canTranscribe;
    transcribe.textContent = ["failed", "uncertain", "empty_transcript", "no_speech"].includes(draft?.status)
      ? "Повторно передать в OpenRouter" : "Расшифровать через OpenRouter";
    use.hidden = !!local || draft?.status !== "ready";
    use.disabled = busy || !cid || input.disabled || input.readOnly ||
      (inserted === draft?.id && !!draft?.transcript && input.value.includes(draft.transcript));
    root.dispatchEvent(new Event("voice-availability"));
  }
  root.addEventListener("voice-mode", () => {
    render();
    if (root.dataset.listening !== "yes") restore(true);
  });
  function install(response) {
    if (!response || typeof response.can_transcribe !== "boolean" || !Object.hasOwn(response, "recording")) {
      throw new Error("voice_state_unavailable");
    }
    canTranscribe = response.can_transcribe;
    draft = response.recording;
    clearTimeout(pollTimer);
    if (draft?.status === "archive_pending") {
      if (!archiveSince) archiveSince = Date.now();
      if (Date.now() - archiveSince < 120000) pollTimer = setTimeout(() => restore(true), 3500);
      else notice = "Полная расшифровка ещё не записана. Нажмите «Проверить состояние» позже.";
    } else {
      archiveSince = 0;
      if (draft?.status === "running") pollTimer = setTimeout(() => restore(true), 1500);
    }
    render();
  }
  async function restore(force = false) {
    const cid = conversation(), generation = epoch;
    if (!cid || loading || busy || (!force && loadedCid === cid)) return;
    loading = true;
    try {
      const r = await http("/api/workspace/voice?conversation_id=" + encodeURIComponent(cid));
      if (generation !== epoch || cid !== conversation()) return;
      if (r.status === 401 || r.status === 403) { accessDenied(); return; }
      if (!r.ok) throw new Error("voice_read_failed");
      loadedCid = cid;
      // A new observation settles an earlier ambiguous transcription request.
      if (["ready", "running", "no_speech"].includes(r.data?.recording?.status)) notice = "";
      install(r.data);
    } catch {
      if (epoch === generation) {
        notice = "Не удалось проверить сохранённую запись.";
        clearTimeout(pollTimer);
        pollTimer = setTimeout(() => { notice = ""; restore(true); }, 3500);
      }
    } finally { if (epoch === generation) { loading = false; render(); } }
  }
  async function persist() {
    if (busy || !local || local.oversized || local.cid !== conversation()) return;
    const item = local, generation = epoch;
    busy = true;
    notice = "Сохраняем запись в рабочем пространстве…";
    render();
    try {
      const r = await fetch("/api/workspace/voice", {method: "POST", credentials: "same-origin", redirect: "error",
        cache: "no-store", body: item.blob, headers: {"Content-Type": item.type, "X-Workspace-Csrf": csrf,
          "X-Workspace-Recording": item.id, "X-Workspace-Conversation": item.cid}});
      if (generation !== epoch || item.cid !== conversation()) return;
      if (r.status === 401 || r.status === 403) { accessDenied(); return; }
      if (!r.ok) {
        const failure = await r.json().catch(() => null);
        if (generation === epoch && failure?.error?.safe_message) {
          notice = failure.error.safe_message + " Запись пока находится в этой вкладке.";
          return;
        }
        throw new Error("voice_upload_failed");
      }
      const result = await r.json();
      if (generation !== epoch || item.cid !== conversation()) return;
      if (result.recording?.id !== item.id) throw new Error("voice_upload_unconfirmed");
      local = null; dropPreview(); notice = "";
      install(result);
    } catch { if (generation === epoch) notice = "Сохранение не подтверждено. Оставьте страницу открытой для повтора."; }
    finally { if (generation === epoch) { busy = false; render(); } }
  }
  save.addEventListener("click", persist);
  transcribe.addEventListener("click", async () => {
    if (transcribe.disabled || !draft) return;
    const cid = conversation(), generation = epoch;
    busy = true; notice = ""; render();
    try {
      const result = await http("/api/workspace/voice/transcribe", {csrf, conversation_id: cid, recording_id: draft.id,
        expected_attempt: draft.attempt, repeat_uncertain: ["failed", "uncertain", "empty_transcript", "no_speech"].includes(draft.status)});
      if (generation !== epoch || cid !== conversation()) return;
      if (result.status === 401 || result.status === 403) { accessDenied(); return; }
      if (!result.ok) {
        const message = result.data?.error?.safe_message;
        if (result.status >= 400 && result.status < 500 && typeof message === "string") {
          notice = message;
          return;
        }
        throw new Error("voice_unconfirmed");
      }
      install(result.data);
    } catch { if (epoch === generation) notice = "Статус распознавания уточняется. Автоматический повтор отключён."; }
    finally {
      if (epoch === generation) { busy = false; render(); restore(true); }
    }
  });
  use.addEventListener("click", () => {
    if (use.disabled || typeof draft?.transcript !== "string") return;
    inserted = draft.id;
    input.value += (input.value && !/\s$/.test(input.value) ? " " : "") + draft.transcript;
    input.dispatchEvent(new Event("input", {bubbles: true}));
    input.focus();
  });
  window.addEventListener("beforeunload", (event) => {
    if (local) {
      event.preventDefault();
      event.returnValue = "";
    }
  });
  function available() {
    return Boolean(loadedCid === conversation() && canTranscribe && !local && !busy);
  }
  function claimId(requests) {
    const id = inserted;
    inserted = null;
    return id && !requests.some(r => r.client_request_id === id) ? id : null;
  }
  input.addEventListener("input", () => { if (!input.value.trim()) inserted = null; });
  return {render, restore, reset, available, claimId, previewDraft};
}

// The analyser observes the live microphone. The recorder receives it with a short delay
// so confirming an onset does not cut off the first syllable. Nothing is recorded in silence.
function openVoiceCapture(media, context, onBegin, onUtterance, onError, isPlaying) {
  const source = context.createMediaStreamSource(media);
  const analyser = context.createAnalyser();
  analyser.fftSize = 1024;
  const delay = context.createDelay(0.5);
  delay.delayTime.value = 0.24;
  const capture = context.createMediaStreamDestination();
  source.connect(analyser);
  source.connect(delay);
  delay.connect(capture);
  const samples = new Float32Array(analyser.fftSize);
  const mime = ["audio/webm;codecs=opus", "audio/ogg;codecs=opus", "audio/mp4"]
    .find(type => MediaRecorder.isTypeSupported(type));
  if (!mime) throw new Error("Браузер не поддерживает доступные форматы записи.");
  let noise = 0.005, onset = 0, lastSpeech = 0, startAt = 0;
  let active = true, current = null, timer = null;
  function finish(limited = false) {
    if (current?.state === "recording") {
      current.limited = limited;
      current.stop();
    }
  }
  function begin(now) {
    const turn = onBegin();
    if (!turn) return;
    const recorder = new MediaRecorder(capture.stream, {mimeType: mime, audioBitsPerSecond: 32000});
    current = recorder;
    const chunks = [];
    let bytes = 0, damaged = false;
    recorder.ondataavailable = e => {
      if (!active || !e.data.size) return;
      chunks.push(e.data);
      bytes += e.data.size;
      if (bytes >= 820 * 1024) finish(true);
    };
    recorder.onerror = () => {
      damaged = true;
      if (active) onError("Запись прервалась. Проверьте микрофон.");
    };
    recorder.onstop = () => {
      if (current === recorder) current = null;
      onset = 0;
      if (!active || damaged) return;
      if (!bytes || bytes > 900 * 1024) { onError("Не удалось получить целую запись реплики."); return; }
      onUtterance(turn, new Blob(chunks, {type: mime}), recorder.limited);
    };
    startAt = lastSpeech = now;
    recorder.start(250);
  }
  function tick() {
    try {
      analyser.getFloatTimeDomainData(samples);
      let sum = 0;
      for (const s of samples) sum += s * s;
      const energy = Math.sqrt(sum / samples.length);
      const now = performance.now();
      const playing = isPlaying();
      const threshold = Math.max(playing ? 0.030 : 0.012, noise * (playing ? 3.8 : 2.8));
      if (current) {
        if (energy > threshold * 0.62) lastSpeech = now;
        if (now - lastSpeech >= 790) finish();
        else if (now - startAt >= 60000) finish(true);
      } else if (energy > threshold) {
        if (!onset) onset = now;
        if (now - onset >= (playing ? 145 : 85)) begin(now);
      } else {
        onset = 0;
        if (!playing) noise = 0.97 * noise + 0.03 * Math.max(0.002, Math.min(energy, 0.035));
      }
    } catch {
      onError("Запись недоступна. Проверьте устройство и разрешение микрофона.");
    }
  }
  timer = window.setInterval(tick, 25);
  return (keepFinished = false) => {
    // A naturally finished recorder can still have dataavailable/onstop queued.
    // A half-spoken phrase at the moment of losing focus is never submitted.
    active = keepFinished && current?.state === "inactive";
    window.clearInterval(timer);
    finish();
    source.disconnect();
    delay.disconnect();
    capture.stream.getTracks().forEach(track => track.stop());
  };
}

function setupVoiceConversation(root, csrf, http, accessDenied, refresh, context, canStart, keepFragment, captions) {
  const panel = root.querySelector("[data-voice-live]");
  if (!panel) return {render() {}, observe() {}, stop() {}, forget() {}};
  const toggle = root.querySelector("[data-live-toggle]");
  const stopAudio = root.querySelector("[data-live-stop-audio]");
  const mic = root.querySelector('[data-chat-operation="voice-once"]');
  const resume = panel.querySelector("[data-live-resume]");
  const retryPaid = panel.querySelector("[data-live-retry]");
  const discard = panel.querySelector("[data-live-discard]");
  const soundLabel = panel.querySelector("[data-live-sound]");
  const speak = panel.querySelector("[data-live-speak]");
  const status = panel.querySelector("[data-live-status]");
  const Audio = window.AudioContext || window.webkitAudioContext;
  const storePrefix = "hermes_ext:voice-turn:";
  const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
  let releaseLock = null, acquiring = false, storageOK = true;
  const mimeOK = window.MediaRecorder && ["audio/webm;codecs=opus", "audio/ogg;codecs=opus", "audio/mp4"]
    .some(t => MediaRecorder.isTypeSupported(t));
  let epoch = 0, listening = false, processing = false, capture = null, media = null, audio = null;
  let queue = [], cid = null, dispatching = false, newest = null, spoken = "", utterance = null;
  let lastSpokenAt = -Infinity, focusedTurn = null, statusTimer = null, permissionBusy = false;
  let hold = null;
  let controller = null, storedFor = null, speakingFor = null, latestTiming = null;
  let finishing = false, awaitingAck = null, audioRanges = [], paintTimer = null;
  let micGeneration = 0, micPaused = false, windowBlurred = false, audioActivated = false;
  const background = () => document.hidden || windowBlurred;

  function recordTiming(model, sample, heard) {
    // Only relative durations and the selected public model. Keep a bounded
    // local sample for this tab; never retain text, audio, IDs or timestamps.
    if (!WORKSPACE_SPEECH_MODELS.includes(model) || !sample
      || ![sample.captureEnd, sample.transcript, sample.answer].every(Number.isFinite)) return;
    const start = sample.captureEnd;
    if (sample.transcript < start || sample.answer < sample.transcript || heard < sample.answer) return;
    try {
      const name = "hermes_ext:voice-latencies:v1";
      const saved = JSON.parse(sessionStorage.getItem(name) || "[]");
      const rows = Array.isArray(saved) ? saved.slice(-255) : [];
      rows.push({model, stt_ms: Math.round(sample.transcript - start),
        answer_after_stt_ms: Math.round(sample.answer - sample.transcript),
        first_audio_after_answer_ms: Math.round(heard - sample.answer), total_ms: Math.round(heard - start)});
      sessionStorage.setItem(name, JSON.stringify(rows));
    } catch { /* Storage is optional. Keep the live panel timings. */ }
  }

  function markPlaying(source) {
    utterance = source;
    toggle.dataset.speaking = source ? "yes" : "no";
    if (stopAudio) stopAudio.disabled = !source;
  }
  function paintPlayback() {
    window.clearTimeout(paintTimer);
    paintTimer = null;
    if (!audio || !audioRanges.length) { markPlaying(null); return; }
    const now = audio.currentTime;
    while (audioRanges.length && now >= audioRanges[0].timing.start + audioRanges[0].timing.duration) {
      const {clip, timing} = audioRanges.shift();
      captions?.progress(speakingFor, clip, timing.offset + timing.duration, timing.full);
    }
    const range = audioRanges[0];
    if (range && audio.state === "running" && now >= range.timing.start) {
      const elapsed = now - range.timing.start;
      if (!utterance) setStatus(capture ? "Hermes говорит. Можно перебить." : "Микрофон выключен. Hermes говорит.");
      markPlaying(range.source);
      spoken = range.clip.text;
      if (range.first) {
        range.first = false;
        if (latestTiming) {
          const heard = Math.max(latestTiming.answer, performance.now() - elapsed * 1000);
          panel.dataset.ttsMs = String(Math.round(heard - latestTiming.captureEnd));
          recordTiming(range.model, latestTiming, heard);
        }
      }
      captions?.progress(speakingFor, range.clip, range.timing.offset + elapsed, range.timing.full);
    } else {
      if (utterance && speakingFor) setStatus(capture ? "Готовим продолжение озвучки. Микрофон включён."
        : "Готовим продолжение озвучки. Микрофон выключен.");
      markPlaying(null);
    }
    if (range) paintTimer = window.setTimeout(paintPlayback, 32);
  }
  function endPlayback() {
    window.clearTimeout(paintTimer);
    paintTimer = null;
    audioRanges = [];
    markPlaying(null);
    lastSpokenAt = performance.now();
  }
  const speech = createServerSpeech({
    csrf, audio: () => audio, audioActivated: () => audioActivated,
    allowed(request, conversation) {
      const state = context(), last = state?.requests.at(-1);
      return (listening || (finishing && speakingFor === request)) && speak.checked && state?.conversation_id === conversation
        && state.admission.allowed && last?.request_id === request && !last.cancel_requested
        && last.status === "result" && last.publication_state === "published";
    },
    pending(request) { speakingFor = request; captions?.confirmed(request); },
    playing(source, clip, first, model, timing) {
      audioRanges.push({source, clip, first, model, timing});
      paintPlayback();
    },
    ended() {
      endPlayback();
      if (speakingFor) setStatus(capture ? "Готовим продолжение озвучки. Микрофон включён."
        : "Готовим продолжение озвучки. Микрофон выключен.");
    },
    idle() {
      endPlayback();
      captions?.finish(speakingFor);
      speakingFor = null;
      if (finishing) {
        finishing = false;
        closeAudio();
        releaseLock?.();
        setStatus("Разговор завершён. Микрофон выключен.");
        render();
      }
    },
    status: setStatus, denied: accessDenied, changed: render,
  });

  function setStatus(value) { if (status.textContent !== value) status.textContent = value; }
  function serverVoice() {
    const saved = speech.settings();
    return saved?.enabled && saved.conversation_id === context()?.conversation_id ? saved : null;
  }
  function recordKey(id) {
    const actor = context()?.current_actor_id;
    const owner = chatScope ? "actor:" + encodeURIComponent(actor || chatScope) + ":" : "";
    return storePrefix + owner + cid + ":" + id;
  }
  // Old releases keyed unfinished turns by chat alone. Verify the recording
  // with the active login before exposing an old entry in an actor's queue.
  let checkedLegacyFor = null;
  async function recoverLegacy(state) {
    const actor = state.current_actor_id, conversation = state.conversation_id;
    if (!chatScope || !actor || checkedLegacyFor === conversation) return;
    checkedLegacyFor = conversation;
    const prefix = storePrefix + conversation + ":";
    try {
      const keys = Object.keys(localStorage).filter(key => key.startsWith(prefix));
      let recovered = false;
      for (const key of keys) {
        const id = key.slice(prefix.length);
        if (!uuid.test(id)) continue;
        const original = localStorage.getItem(key);
        let turn;
        try { turn = JSON.parse(original); } catch { continue; }
        if (turn?.id !== id || !Number.isSafeInteger(turn.order)) continue;
        const verified = await http("/api/workspace/voice?conversation_id=" + encodeURIComponent(conversation)
          + "&recording_id=" + encodeURIComponent(id));
        if (context()?.current_actor_id !== actor || context()?.conversation_id !== conversation) return;
        if (!verified.ok || verified.data?.recording?.id !== id || localStorage.getItem(key) !== original) continue;
        const scopedKey = recordKey(id);
        if (localStorage.getItem(scopedKey) === null) localStorage.setItem(scopedKey, original);
        localStorage.removeItem(key);
        recovered = true;
      }
      if (recovered) { recover(conversation, true); render(); }
    } catch { /* Leave unverified old entries intact for a subsequent visit. */ }
  }

  function remember(turn) {
    // The server binds individual recordings to the verified actor. Only identifiers, order
    // and request flags are persisted here. Audio and both versions of the text stay out.
    try {
      localStorage.setItem(recordKey(turn.id), JSON.stringify({
        id: turn.id, order: turn.order, choice: turn.choice, model: turn.model,
        ...(turn.held ? {held: true} : {}), ...(turn.spoken ? {spoken: true} : {}), requested: !!turn.requested, submitting: !!turn.submitting, choiceChanged: !!turn.choiceChanged
      }));
    } catch {
      throw new Error("Браузер не сохранил идентификатор реплики. Проверьте доступное место и разрешения сайта.");
    }
  }
  function complete(turn) {
    localStorage.removeItem(recordKey(turn.id));
    queue = queue.filter(t => t.id !== turn.id);
  }
  function recover(id, force = false) {
    if (!id || (!force && storedFor === id)) return;
    const old = new Map((cid === id ? queue : []).map(t => [t.id, t]));
    storedFor = cid = id;
    const prefix = recordKey("");
    const found = [];
    try {
      for (let i = 0; i < localStorage.length; i++) {
        const key = localStorage.key(i);
        if (!key?.startsWith(prefix)) continue;
        let t;
        try { t = JSON.parse(localStorage.getItem(key)); } catch { continue; }
        if (!t || key !== prefix + t.id || !uuid.test(t.id) || !Number.isSafeInteger(t.order)) continue;
        found.push(Object.assign(old.get(t.id) || {}, {id: t.id, order: t.order, model: t.model,
          choice: t.choice, held: t.held === true, spoken: t.spoken === true, requested: t.requested === true, submitting: t.submitting === true,
          choiceChanged: t.choiceChanged === true}));
      }
      queue = found.sort((a, b) => a.order - b.order || a.id.localeCompare(b.id));
      storageOK = true;
    } catch {
      storageOK = false;
      setStatus("Для восстановления реплик нужен доступ к хранилищу сайта в браузере.");
      return;
    }
    if (queue.length && !old.size) setStatus("Есть сохранённые голосовые реплики этой беседы. Можно проверить их и продолжить отправку.");
  }
  // A tab closed or reloaded by the browser releases its Web Lock automatically.
  // The next tab must explicitly acquire the same lock and re-read the per-turn index.
  async function exclusive(action, expectedTurn = null) {
    const id = context()?.conversation_id, before = epoch;
    if (!id || acquiring || releaseLock || !navigator.locks?.request) return;
    acquiring = true;
    render();
    try {
      await navigator.locks.request(storePrefix + id, {ifAvailable: true}, async lock => {
        if (epoch !== before || context()?.conversation_id !== id) return;
        if (!lock) {
          setStatus("Разговор уже открыт в другой вкладке. Завершите его там перед продолжением здесь.");
          return;
        }
        recover(id, true);
        if (!storageOK || (expectedTurn && queue[0]?.id !== expectedTurn)) return;
        const held = new Promise(resolve => { releaseLock = resolve; });
        acquiring = false;
        try {
          const operation = Promise.resolve(action()).then(() => (listening || processing || finishing) ? held : undefined);
          await Promise.race([operation, held]);
        } finally { releaseLock = null; }
      });
    } catch (error) {
      stop(error instanceof Error ? error.message : "Браузер не подтвердил доступ к сохранённым репликам.");
    } finally { acquiring = false; render(); }
  }
  window.addEventListener("storage", event => {
    if (!cid || !context() || listening || processing || acquiring || releaseLock) return;
    if (event.key !== null && !event.key.startsWith(recordKey(""))) return;
    recover(cid, true);
    render();
  });
  function render() {
    const state = context();
    if (state) { recover(state.conversation_id); recoverLegacy(state); speech.load(state.conversation_id); }
    if ((listening || processing || finishing) && (!state || state.conversation_id !== cid)) {
      stop("Доступ к разговору не подтверждён. Микрофон выключен.");
      return;
    }
    toggle.disabled = !listening && (!state || acquiring || processing || finishing || !storageOK || !navigator.locks?.request ||
      !canStart() || !mimeOK || !Audio ||
      !navigator.mediaDevices?.getUserMedia || !window.crypto?.randomUUID || queue.length > 0);
    toggle.title = listening ? "Завершить голосовой разговор" : "Начать голосовой разговор";
    toggle.setAttribute("aria-label", toggle.title);
    mic.disabled = !hold && (!state || !canStart() || !mimeOK || !navigator.mediaDevices?.getUserMedia ||
      !navigator.locks?.request || !window.crypto?.randomUUID || !storageOK || listening || processing || finishing || acquiring || queue.length > 0);
    mic.setAttribute("aria-pressed", String(hold?.recorder?.state === "recording" && !hold.released));
    mic.title = hold ? "Отпустите, чтобы отправить · Escape для отмены" : "Удерживайте, чтобы записать и отправить голосовое";
    mic.setAttribute("aria-label", mic.title);
    toggle.setAttribute("aria-pressed", String(listening));
    resume.hidden = listening || processing || finishing || !state || !queue.length;
    resume.textContent = queue[0]?.choiceChanged ? "Отправить с выбранной сейчас моделью" : "Продолжить сохранённые реплики";
    retryPaid.hidden = resume.hidden || !queue[0]?.repeatable;
    discard.hidden = resume.hidden || !queue[0]?.removable;
    discard.textContent = queue[0]?.abandonCheck ? "Убрать квитанцию из проверки" : "Отменить эту голосовую реплику";
    resume.disabled = retryPaid.disabled = discard.disabled = acquiring || !storageOK || !navigator.locks?.request;
    if (state && !navigator.locks?.request) setStatus("Для голосового разговора нужен браузер с поддержкой координации вкладок Web Locks.");
    soundLabel.hidden = !listening;
    speak.disabled = !state || !serverVoice();
    const saved = speech.settings();
    const selected = saved?.models.find(model => model.id === saved.model_id);
    soundLabel.title = speak.disabled ? "Серверное озвучивание недоступно или отключено. Проверьте раздел «Настройки»."
      : selected.label + " — " + selected.price_label + " · только русский";
  }
  let answerNotice = null;
  function cancelAnswerNotice() {
    answerNotice?.abort();
    answerNotice = null;
  }
  async function watchAnswer(request, turn, n) {
    cancelAnswerNotice();
    const watch = new window.AbortController();
    answerNotice = watch;
    const valid = () => answerNotice === watch && current(n) && focusedTurn === turn && newest === turn
      && listening && speak.checked;
    try {
      while (valid()) {
        const result = await workspaceSpeechHTTP("/api/workspace/requests/" + encodeURIComponent(request)
          + "/voice-notice?conversation_id=" + encodeURIComponent(cid), undefined, watch.signal);
        if (!valid()) return;
        if ([401, 403].includes(result.status)) { accessDenied(); return; }
        if (!result.ok || !["refresh", "waiting"].includes(result.data?.notice)) return;
        if (result.data.notice === "refresh") {
          await refresh();
          // An existing in-flight snapshot may have begun before the commit.
          if (valid()) await refresh();
          return;
        }
      }
    } catch { /* The ordinary event stream remains subscribed. */ }
    finally { if (answerNotice === watch) answerNotice = null; }
  }
  function hush() {
    cancelAnswerNotice();
    speech.cancel();
    captions?.finish();
    endPlayback();
    utterance = speakingFor = null;
  }
  function closeAudio() {
    if (audio && audio.state !== "closed") audio.close().catch(() => {});
    audio = null;
    audioActivated = false;
  }
  function releaseMicrophone(keepFinished = false) {
    ++micGeneration;
    capture?.(keepFinished);
    capture = null;
    media?.getTracks().forEach(track => track.stop());
    media = null;
  }
  function stop(message = "", finishSpeech = false) {
    const wasOpen = listening || processing;
    finishing = finishSpeech && Boolean(speakingFor);
    ++epoch;
    if (hold) {
      const active = hold;
      hold = null;
      if (active.recorder?.state === "recording") active.recorder.stop();
    }
    listening = processing = dispatching = false;
    newest = focusedTurn = awaitingAck = null;
    if (!finishing) releaseLock?.();
    clearInterval(statusTimer);
    statusTimer = null;
    controller?.abort();
    controller = null;
    releaseMicrophone();
    micPaused = false;
    cancelAnswerNotice();
    if (!finishing) {
      hush();
      closeAudio();
      spoken = "";
    }
    root.dataset.listening = "no";
    if (wasOpen) root.dispatchEvent(new Event("voice-mode"));
    if (message) setStatus(finishing ? "Микрофон выключен. Завершаем озвучку ответа." : message);
    render();
  }
  function current(n) { return epoch === n && (listening || processing) && context()?.conversation_id === cid; }
  function check(result) {
    if (result.status === 401 || result.status === 403) {
      accessDenied();
      throw new Error("Доступ к разговору завершён.");
    }
    if (!result.ok) throw new Error(result.data?.error?.safe_message || "Сервер не подтвердил состояние реплики.");
    return result.data;
  }
  function rowFrom(data, turn) {
    if (data?.can_transcribe !== true) throw new Error("Распознавание сейчас недоступно.");
    if (data.recording?.id !== turn.id) throw new Error("Не удалось найти подтверждение сохранения этой реплики.");
    return data.recording;
  }
  async function lookup(turn) {
    const reply = await http("/api/workspace/voice?conversation_id=" + encodeURIComponent(cid)
      + "&recording_id=" + encodeURIComponent(turn.id));
    if (reply.status === 404 || (reply.ok && !reply.data?.recording)) {
      turn.absent = turn.removable = true;
      throw new Error("Сохранение записи не подтверждено. Можно убрать её из очереди отправки.");
    }
    turn.absent = false;
    return rowFrom(check(reply), turn);
  }
  async function upload(turn, n) {
    const response = await fetch("/api/workspace/voice", {method: "POST", credentials: "same-origin",
      cache: "no-store", redirect: "error", signal: controller.signal, body: turn.blob,
      headers: {"Content-Type": turn.blob.type.split(";")[0], "X-Workspace-Csrf": csrf,
        "X-Workspace-Conversation": cid, "X-Workspace-Recording": turn.id, "X-Workspace-Voice-Mode": turn.held ? "push_to_talk" : "conversation"}});
    if (!current(n)) return;
    rowFrom(check({ok: response.ok, status: response.status, data: await response.json()}), turn);
    turn.blob = null;
    turn.absent = false;
  }
  function isEcho(value, playback) {
    const words = s => (s || "").toLocaleLowerCase("ru").replace(/ё/g, "е").match(/[\p{L}\p{N}]+/gu)?.join(" ") || "";
    const heard = words(value), said = words(playback);
    if (!heard || !said) return false;
    return heard === said || (heard.split(" ").length >= 3 && (" " + said + " ").includes(" " + heard + " "));
  }
  async function confirmedReceipt(turn, n) {
    const seen = new Set();
    let path = "/api/workspace/chat";
    while (current(n)) {
      const page = check(await http(path));
      if (!current(n)) return false;
      if (page.conversation_id !== cid || !Array.isArray(page.requests)) throw new Error("Не удалось сверить квитанции этой беседы.");
      if (page.requests.some(r => r.client_request_id === turn.id && r.receipt === "workspace:" + r.request_id)) return true;
      if (!page.has_older) return false;
      if (!uuid.test(page.older_cursor) || seen.has(page.older_cursor)) throw new Error("Не удалось проверить всю историю квитанций.");
      seen.add(page.older_cursor);
      path = "/api/workspace/chat?before=" + encodeURIComponent(page.older_cursor);
    }
    return false;
  }
  async function transmit(turn, n) {
    if (turn.submitting) {
      if (await confirmedReceipt(turn, n) || !current(n)) return;
      turn.abandonCheck = turn.removable = true;
      throw new Error("Исход отправки пока неизвестен. Квитанция не найдена. Повторную отправку не выполняем.");
    }
    if (turn.upload) { await turn.upload; turn.upload = null; }
    if (!current(n)) return;
    let row;
    if (turn.blob) {
      // A lost upload acknowledgement is reconciled by ID before re-upload.
      const prior = await http("/api/workspace/voice?conversation_id=" + encodeURIComponent(cid)
        + "&recording_id=" + encodeURIComponent(turn.id));
      if (!current(n)) return;
      if (prior.status === 404 || (prior.ok && !prior.data?.recording)) {
        turn.absent = turn.removable = true;
        await upload(turn, n);
      }
      else rowFrom(check(prior), turn);
    }
    if (!current(n)) return;
    row = await lookup(turn);
    if (!current(n)) return;
    if (row.status === "discarded") return;
    turn.observedAttempt = row.attempt;
    const repeatable = ["failed", "uncertain", "empty_transcript", "no_speech"].includes(row.status);
    turn.removable = repeatable || row.status === "saved";
    turn.repeatable = repeatable || (row.status === "saved" && turn.requested);
    if (row.status === "saved" || (repeatable && turn.repeatAttempt === row.attempt)) {
      if (turn.requested && turn.repeatAttempt !== row.attempt)
        throw new Error("Отправка на распознавание не подтверждена. Сверьте статус или явно выберите повтор.");
      delete turn.repeatAttempt;
      turn.requested = true;
      remember(turn);
      row = rowFrom(check(await http("/api/workspace/voice/transcribe", {csrf, conversation_id: cid,
        recording_id: turn.id, expected_attempt: row.attempt, repeat_uncertain: repeatable})), turn);
    }
    const started = performance.now();
    while (current(n) && ["running", "archive_pending"].includes(row.status)) {
      if (performance.now() - started > 125000) throw new Error("Результат ещё не подтверждён. Реплику можно проверить позже.");
      if (row.status === "archive_pending") setStatus("Речь распознана. Ожидаем сохранения полной расшифровки.");
      const elapsed = performance.now() - started;
      const wait = !turn.held && row.status === "running" && elapsed < 3000 ? 250 : 1000;
      await new Promise(resolve => setTimeout(resolve, wait));
      if (!current(n)) return;
      row = await lookup(turn);
    }
    if (!current(n)) return;
    turn.observedAttempt = row.attempt;
    turn.removable = turn.repeatable = ["no_speech", "empty_transcript", "failed", "uncertain"].includes(row.status);
    if (row.status === "no_speech" || row.status === "empty_transcript")
      throw new Error("Текст реплики не получен. Запись можно явно отменить или повторить распознавание (возможна оплата).");
    if (row.status !== "ready" || typeof row.transcript !== "string" || !row.transcript.trim()) {
      throw new Error("Полную расшифровку подтвердить не удалось. Повторное платное распознавание не запускалось.");
    }
    if (isEcho(row.transcript, turn.playback)) return;
    if (turn.ended && newest === turn.id) latestTiming = {captureEnd: turn.ended, transcript: performance.now()};
    turn.submitting = true;
    remember(turn);
    if (turn.spoken && !turn.held && newest === turn.id) awaitingAck = turn.id;
    const res = await http("/api/workspace/requests", {csrf, client_request_id: turn.id,
      ...(turn.spoken && !turn.held ? {spoken_reply: true} : {}),
      conversation_id: cid, text: row.transcript, expected_model_choice: turn.choice, expected_model_id: turn.model});
    if (!current(n)) return;
    if (awaitingAck === turn.id) awaitingAck = null;
    if (res.data?.accepted === false) {
      turn.submitting = false;
      remember(turn);
    }
    if (res.data?.accepted === false && ["model_choice_changed", "model_choice_unavailable"].includes(res.data.error?.code)) {
      turn.choiceChanged = true;
      remember(turn);
      throw new Error("Модель беседы изменилась. Проверьте настройки перед отправкой сохранённой реплики.");
    }
    const ack = check(res);
    if (ack.client_request_id !== turn.id || ack.receipt !== "workspace:" + ack.request_id || ack.conversation_id !== cid)
      throw new Error("Квитанция обращения не подтверждена. Сначала проверьте сохранённое состояние.");
    if (newest === turn.id && turn.spoken === true && !turn.held && ack.spoken_reply === true
      && listening && speak.checked) {
      focusedTurn = turn.id;
      watchAnswer(ack.request_id, turn.id, n);
    } else if (newest === turn.id) captions?.finish(ack.request_id);
    await refresh();
  }
  async function drain(n, heldMessage = "") {
    if (dispatching || !current(n)) return;
    dispatching = true;
    try {
      while (current(n) && queue.length) {
        const turn = queue[0];
        setStatus("Сохраняем и распознаём реплику" + (capture ? ". Микрофон включён." : "."));
        await transmit(turn, n);
        if (!current(n)) return;
        complete(turn);
      }
      if (!current(n)) return;
      if (!listening) stop(heldMessage || "Сохранённые реплики проверены. Микрофон выключен.");
      else if (!utterance) setStatus(capture ? "Микрофон включён. Ответ Hermes появится в чате." : "Микрофон выключен. Ждём ответ Hermes.");
    } catch (e) {
      if (current(n)) stop(e instanceof Error ? e.message : "Не удалось обработать голосовую реплику.");
    } finally { if (epoch === n) { dispatching = false; render(); } }
  }
  function expectsSpeech(request) {
    return Boolean(listening && speak.checked && serverVoice() && newest === request.client_request_id
      && (awaitingAck === newest || focusedTurn === newest || speakingFor === request.request_id));
  }
  function observe(state) {
    if (!listening && !finishing) return;
    if (speakingFor) {
      const last = state.requests.at(-1);
      if (last?.request_id !== speakingFor || last.cancel_requested || last.status !== "result"
        || last.publication_state !== "published" || !state.admission.allowed) hush();
    }
    const expected = focusedTurn || awaitingAck;
    if (!expected || newest !== expected || !listening || !state.admission.allowed) return;
    const index = state.requests.findIndex(r => r.client_request_id === expected);
    const request = state.requests[index];
    if (!request) return;
    if (index < state.requests.length - 1 || request.cancel_requested || request.publication_state === "withheld"
      || ["error", "cancelled", "cancelling"].includes(request.status)) { focusedTurn = null; hush(); return; }
    if (request.status !== "result" || request.publication_state !== "published") return;
    const result = state.messages.find(m => m.request_id === request.request_id && m.author === "hermes"
      && ["result", "message"].includes(m.kind) && m.text.trim());
    if (!result || !speak.checked || !serverVoice()) return;
    captions?.wait(request.request_id, result.id);
    // A snapshot can arrive between submission and acknowledgement. Defer its
    // paint, but start paid speech only after the server grants spoken_reply.
    if (!focusedTurn) return;
    focusedTurn = null;
    if (latestTiming) {
      latestTiming.answer = performance.now();
      panel.dataset.sttMs = String(Math.round(latestTiming.transcript - latestTiming.captureEnd));
      panel.dataset.answerMs = String(Math.round(latestTiming.answer - latestTiming.captureEnd));
      delete panel.dataset.ttsMs;
    }
    cancelAnswerNotice();
    speech.start(state.conversation_id, request.request_id).finally(() => captions?.finish(request.request_id));
  }
  async function renew(n) {
    if (!current(n) || permissionBusy) return;
    permissionBusy = true;
    try {
      await refresh();
      if (!current(n)) return;
      const data = check(await http("/api/workspace/voice?permission_only=1&conversation_id=" + encodeURIComponent(cid)));
      if (current(n) && data.can_transcribe !== true) stop("Допуск к распознаванию отозван. Микрофон выключен.");
    } catch { if (current(n)) stop("Не удалось подтвердить доступ. Микрофон выключен."); }
    finally { permissionBusy = false; }
  }
  async function start() {
    if (background() || !context() || !canStart() || queue.length) return;
    const n = ++epoch;
    listening = true;
    cid = context().conversation_id;
    speech.load(cid, true);
    controller = new AbortController();
    root.dataset.listening = "yes";
    root.dispatchEvent(new Event("voice-mode"));
    setStatus("Браузер запрашивает микрофон.");
    render();
    try {
      // Resume inside the initiating user gesture, including browsers with autoplay restrictions.
      audio = new Audio();
      statusTimer = window.setInterval(() => renew(n), 3500);
      await openMicrophone(n);
    } catch {
      if (current(n)) stop("Не удалось начать разговор. Проверьте доступ браузера к звуку.");
    }
  }
  async function openMicrophone(n) {
    const attempt = ++micGeneration;
    const wanted = () => current(n) && listening && attempt === micGeneration && !background();
    try {
      const activation = audio.resume().then(() => true, () => false);
      const stream = await navigator.mediaDevices.getUserMedia({audio: {echoCancellation: true, noiseSuppression: true},
        video: false});
      if (!wanted()) { stream.getTracks().forEach(t => t.stop()); return; }
      media = stream;
      let activationTimer;
      try {
        await Promise.race([activation, new Promise(resolve => { activationTimer = setTimeout(resolve, 4000); })]);
      } finally { clearTimeout(activationTimer); }
      if (!wanted()) return;
      if (audio.state !== "running") throw new Error("Браузер приостановил обработку звука.");
      audioActivated = true;
      media.getAudioTracks()[0].addEventListener("ended", () => { if (wanted()) stop("Микрофон отключён."); });
      const release = openVoiceCapture(media, audio, () => {
        const state = context();
        if (!wanted() || !state) return null;
        if (!canStart()) { stop("Завершите выбор модели и начните разговор снова."); return null; }
        if (queue.length >= 3) { stop("Три записи ожидают обработки. Завершите сохранённые реплики."); return null; }
        const turn = {id: crypto.randomUUID(), choice: state.model_choice, model: state.selected_model_id,
          spoken: speak.checked && Boolean(serverVoice()),
          playback: utterance || performance.now() - lastSpokenAt < 450 ? spoken : ""};
        newest = turn.id;
        focusedTurn = null;
        hush();
        setStatus("Слышу реплику…");
        return turn;
      }, (turn, blob, limited) => {
        if (!current(n)) return;
        if (limited) {
          stop("Достигнут предел одной реплики. Фрагмент доступен для прослушивания и ручной отправки.");
          keepFragment({id: turn.id, cid, type: blob.type.split(";")[0], blob, incomplete: true});
          return;
        }
        turn.spoken = turn.spoken && speak.checked && Boolean(serverVoice());
        turn.ended = performance.now();
        turn.blob = blob;
        turn.order = Math.max(Date.now(), (queue.at(-1)?.order || 0) + 1);
        try { remember(turn); }
        catch (error) {
          stop(error.message);
          keepFragment({id: turn.id, cid, type: blob.type.split(";")[0], blob});
          return;
        }
        queue.push(turn);
        // Upload while the preceding turn is being transcribed; submit accepted turns in order.
        turn.upload = upload(turn, n).catch(() => {});
        drain(n);
      }, message => { if (wanted()) stop(message); }, () => !!utterance);
      if (!wanted()) { release(); return; }
      capture = release;
      if (speakingFor) {
        setStatus(utterance ? "Hermes говорит. Можно перебить." : "Микрофон включён. Готовим озвучивание.");
        return;
      }
      setStatus(serverVoice() ? "Микрофон включён. Слушаю." :
        "Микрофон включён. Серверное озвучивание недоступно или отключено; проверьте «Настройки». Ответы появятся в чате.");
    } catch (e) {
      if (!wanted()) return;
      if (audioActivated) {
        releaseMicrophone();
        setStatus("Микрофон недоступен. Текущий ответ остаётся в разговоре. Чтобы снова говорить, начните разговор ещё раз.");
      } else stop(e.name === "NotAllowedError" ? "Доступ к микрофону не разрешён." :
        "Не удалось начать разговор. Проверьте микрофон и доступ браузера к звуку.");
    }
  }
  // The held gesture and the continuous conversation share a per-conversation lock,
  // an idempotent request UUID and the same durable queue. Release authorizes one turn.
  function beginHold(key) {
    if (hold || mic.disabled) return;
    const state = context();
    if (!state) return;
    const gesture = {key, cid: state.conversation_id, released: false, recorder: null};
    const turn = {id: crypto.randomUUID(), held: true, choice: state.model_choice, model: state.selected_model_id};
    hold = gesture;
    exclusive(async () => {
      if (hold !== gesture || gesture.released || queue.length || !canStart()) return;
      processing = true;
      const n = ++epoch;
      controller = new AbortController();
      setStatus("Разрешите микрофон и удерживайте кнопку, пока говорите.");
      render();
      try {
        const stream = await navigator.mediaDevices.getUserMedia({audio: true, video: false});
        if (hold !== gesture || !current(n)) { stream.getTracks().forEach(t => t.stop()); return; }
        media = stream;
        const mime = ["audio/webm;codecs=opus", "audio/ogg;codecs=opus", "audio/mp4"]
          .find(t => MediaRecorder.isTypeSupported(t));
        const recorder = new MediaRecorder(stream, {mimeType: mime, audioBitsPerSecond: 32000});
        gesture.recorder = recorder;
        const chunks = [];
        let bytes = 0, limited = false;
        const limit = () => {
          if (recorder.state === "recording") { limited = true; recorder.stop(); }
        };
        const stopped = new Promise((resolve, reject) => {
          recorder.ondataavailable = e => {
            if (!e.data.size) return;
            bytes += e.data.size;
            chunks.push(e.data);
            if (bytes > 850 * 1024) limit();
          };
          recorder.onerror = () => reject(new Error("Браузер прервал запись."));
          recorder.onstop = resolve;
        });
        stream.getAudioTracks()[0].addEventListener("ended", () => {
          if (hold === gesture && !gesture.released) stop("Микрофон отключён. Запись отменена.");
        }, {once: true});
        const sliceMs = 250;
        recorder.start(sliceMs);
        gesture.startedAt = performance.now();
        setStatus("Идёт запись. Отпустите, чтобы отправить.");
        render();
        statusTimer = setInterval(() => renew(n), 3500);
        const durationTimer = setTimeout(limit, 60000);
        try { await stopped; } finally { clearTimeout(durationTimer); }
        if (!current(n) || hold !== gesture) return;
        clearInterval(statusTimer);
        statusTimer = null;
        media.getTracks().forEach(t => t.stop());
        media = hold = null;
        const blob = new Blob(chunks, {type: mime});
        // A tap shorter than one encoder slice is not a held utterance.
        if (!bytes || (!limited && (!gesture.released || gesture.releasedAt - gesture.startedAt < sliceMs))) {
          stop("Запись не отправлена. Удерживайте микрофон, пока говорите.");
          return;
        }
        if (limited || bytes > 900 * 1024) {
          stop("Достигнут предел записи. Фрагмент оставлен в черновике.");
          keepFragment({id: turn.id, cid, type: mime.split(";")[0], blob, incomplete: true, oversized: bytes > 900 * 1024});
          return;
        }
        turn.blob = blob;
        turn.order = Date.now();
        try { remember(turn); }
        catch (e) {
          stop(e.message);
          keepFragment({id: turn.id, cid, type: mime.split(";")[0], blob});
          return;
        }
        queue.push(turn);
        await drain(n, "Голосовое сообщение отправлено.");
      } catch (e) {
        if (current(n)) stop(e.name === "NotAllowedError" ? "Доступ к микрофону не разрешён." :
          "Не удалось записать голосовое сообщение. Проверьте микрофон.");
      }
    }).finally(() => {
      if (hold === gesture) hold = null;
      render();
    });
  }
  function finishHold(key, cancel = false) {
    if (!hold || hold.key !== key || hold.released) return;
    hold.released = true;
    hold.releasedAt = performance.now();
    if (cancel || !hold.recorder) {
      stop(cancel ? "Запись отменена." : "Микрофон ещё не начал запись. Удерживайте кнопку после разрешения.");
    } else if (hold.recorder.state === "recording") {
      hold.recorder.stop();
    }
    // A time/size limit may have already stopped the encoder. Its pending
    // onstop event still owns the captured fragment.
  }
  mic.addEventListener("pointerdown", e => {
    if (e.button !== 0 || !e.isPrimary || mic.disabled || hold) return;
    e.preventDefault();
    mic.focus({preventScroll: true});
    mic.setPointerCapture(e.pointerId);
    beginHold(e.pointerId);
  });
  // Capture keeps the release attached to the original button even when a status
  // message or the mobile keyboard moves the composer during recording.
  mic.addEventListener("pointerup", e => finishHold(e.pointerId));
  for (const name of ["pointercancel", "lostpointercapture"]) {
    mic.addEventListener(name, e => finishHold(e.pointerId, true));
  }
  mic.addEventListener("contextmenu", e => e.preventDefault());
  mic.addEventListener("keydown", e => {
    if (e.key !== " " && e.key !== "Enter") return;
    e.preventDefault();
    if (!e.repeat) beginHold(e.key);
  });
  mic.addEventListener("keyup", e => {
    if (e.key === " " || e.key === "Enter") { e.preventDefault(); finishHold(e.key); }
  });
  const cancelHold = () => { if (hold) finishHold(hold.key, true); };
  mic.addEventListener("blur", cancelHold);
  window.addEventListener("blur", cancelHold);
  window.addEventListener("keydown", e => { if (e.key === "Escape") cancelHold(); });
  toggle.addEventListener("click", () => {
    if (listening) stop("Разговор завершён. Принятые Hermes поручения остаются в чате.", true);
    else if (!toggle.disabled) exclusive(start);
  });
  stopAudio?.addEventListener("click", () => {
    if (!utterance || stopAudio.disabled) return;
    hush();
    setStatus(listening ? "Озвучка остановлена. Микрофон включён." : "Озвучка остановлена. Микрофон выключен.");
  });
  function resumeTurns() {
    if (!queue.length || !context() || processing || listening) return;
    processing = true;
    controller = new AbortController();
    render();
    drain(++epoch);
  }
  resume.addEventListener("click", () => exclusive(() => {
    if (queue[0]?.choiceChanged) {
      if (!canStart() || !context()) return;
      queue[0].choice = context().model_choice;
      queue[0].model = context().selected_model_id;
      queue[0].choiceChanged = false;
      remember(queue[0]);
    }
    resumeTurns();
  }, queue[0]?.id));
  retryPaid.addEventListener("click", () => exclusive(() => {
    const turn = queue[0];
    if (!turn?.repeatable || !Number.isInteger(turn.observedAttempt)) return;
    turn.repeatAttempt = turn.observedAttempt;
    resumeTurns();
  }, queue[0]?.id));
  discard.addEventListener("click", () => exclusive(async () => {
    const turn = queue[0];
    if (processing || listening || !context() || !turn?.removable) return;
    processing = true;
    const n = ++epoch;
    render();
    try {
      if (turn.abandonCheck) {
        await confirmedReceipt(turn, n);
      } else if (turn.absent) {
        const verified = await http("/api/workspace/voice?conversation_id=" + encodeURIComponent(cid)
          + "&recording_id=" + encodeURIComponent(turn.id));
        if (verified.status !== 404 && !(verified.ok && !verified.data?.recording))
          throw new Error("Состояние записи изменилось.");
      } else {
        check(await http("/api/workspace/voice/discard", {csrf, conversation_id: cid, recording_id: turn.id,
          expected_attempt: turn.observedAttempt}));
      }
      if (!current(n)) return;
      complete(turn);
      stop(turn.abandonCheck ? "Квитанция снята с проверки. Принятые поручения остаются в чате." :
        "Голосовая реплика отменена. Принятые текстовые обращения сохранены.");
    } catch { if (current(n)) stop("Отмена не подтверждена. Проверьте состояние."); }
  }, queue[0]?.id));
  speak.addEventListener("change", () => {
    if (!speak.checked) {
      focusedTurn = null;
      hush();
      if (listening) setStatus("Озвучивание выключено. Микрофон включён. Ответы появятся в чате.");
    }
  });
  root.addEventListener("voice-availability", render);
  function syncFocus() {
    if (background()) {
      if (hold && !hold.released) { cancelHold(); return; }
      if (listening && !micPaused) {
        micPaused = true;
        releaseMicrophone(true);
        setStatus("Микрофон на паузе. Озвучивание продолжится в этой вкладке.");
      }
    } else if (listening && micPaused) {
      micPaused = false;
      openMicrophone(epoch);
    } else if (finishing && audio?.state !== "running") audio?.resume().catch(() => {});
  }
  document.addEventListener("visibilitychange", syncFocus);
  window.addEventListener("blur", () => { windowBlurred = true; syncFocus(); });
  window.addEventListener("focus", () => { windowBlurred = false; syncFocus(); });
  window.addEventListener("beforeunload", e => {
    if (queue.some(t => t.blob)) { e.preventDefault(); e.returnValue = ""; }
  });
  function forget() {
    speech.forget();
    stop("Доступ завершён. Микрофон выключен.");
    queue = [];
    storedFor = cid = null;
  }
  return {render, stop, observe, forget, expectsSpeech};
}


function setupSidebarControls() {
  const shell = document.querySelector(".workspace-shell");
  const sidebar = document.querySelector("[data-sidebar]");
  const resizer = document.querySelector("[data-sidebar-resizer]");
  const toggle = document.querySelector("[data-sidebar-toggle]");
  if (!shell || !sidebar || !resizer || !toggle) return;
  const key = "hermes_ext.workspace.sidebar";
  const min = 176, max = 360;
  let width = 226, collapsed = false;
  try {
    const saved = JSON.parse(localStorage.getItem(key) || "{}");
    if (Number.isFinite(saved.width)) width = Math.max(min, Math.min(max, saved.width));
    collapsed = saved.collapsed === true;
  } catch { /* Defaults are usable when storage is disabled. */ }
  const apply = () => {
    document.documentElement.style.setProperty("--sidebar-width", width + "px");
    document.body.classList.toggle("sidebar-collapsed", collapsed);
    toggle.setAttribute("aria-label", collapsed ? "Показать боковую панель" : "Скрыть боковую панель");
    toggle.title = collapsed ? "Показать боковую панель" : "Скрыть боковую панель";
    resizer.setAttribute("aria-valuenow", String(width));
    try { localStorage.setItem(key, JSON.stringify({width, collapsed})); } catch { /* Optional preference. */ }
  };
  toggle.addEventListener("click", () => { collapsed = !collapsed; apply(); });
  const setWidth = value => { width = Math.max(min, Math.min(max, Math.round(value))); collapsed = false; apply(); };
  resizer.addEventListener("keydown", event => {
    if (event.key === "ArrowLeft" || event.key === "ArrowRight") {
      event.preventDefault(); setWidth(width + (event.key === "ArrowRight" ? 12 : -12));
    } else if (event.key === "Home") { event.preventDefault(); setWidth(min); }
    else if (event.key === "End") { event.preventDefault(); setWidth(max); }
  });
  let pointer = null;
  resizer.addEventListener("pointerdown", event => {
    if (event.button !== 0 || window.matchMedia("(max-width: 760px)").matches) return;
    pointer = event.pointerId; resizer.setPointerCapture(pointer); resizer.dataset.dragging = "true";
    setWidth(event.clientX - shell.getBoundingClientRect().left);
  });
  resizer.addEventListener("pointermove", event => {
    if (pointer !== event.pointerId) return;
    setWidth(event.clientX - shell.getBoundingClientRect().left);
  });
  const finish = event => {
    if (pointer !== event.pointerId) return;
    pointer = null; delete resizer.dataset.dragging;
  };
  resizer.addEventListener("pointerup", finish);
  resizer.addEventListener("pointercancel", finish);
  apply();
}
setupSidebarControls();

;(() => {
  "use strict";
  const root = document.querySelector("[data-e5-root]");
  const home = document.querySelector("[data-e5-switch]");
  const chatRoot = document.querySelector("[data-chat-csrf]");
  const mvp = [root,home,chatRoot,document.body].some(n=>n?.dataset.e5Mvp==="1");
  const csrf = document.querySelector('.return-form input[name="csrf"]')?.value;
  if (!csrf || (!root && !home && !chatRoot)) return;
  const titles = {unknown:"Состояние неизвестно",draft:"Черновик",active:"Активен",paused:"На паузе",
    completed:"Завершён",cancelled:"Отменено",accepted:"Принято к работе",working:"В работе",waiting:"Ждём",
    review:"На проверке",done:"Выполнено",candidate:"Нужно решение",planned:"Запланирован",
    ongoing:"Постоянный",finite:"Конечный",open:"Открыто",partial:"Получена часть",received:"Получено",
    accept:"Принято",return:"Возвращено",supersede:"Заменено",assigned:"Назначено",delivered:"Передано",
    removed:"Снят",module:"Модуль",stage:"Этап",overdue:"Срок прошёл, работа открыта",
    unconfirmed_after_due:"Результат после срока не подтверждён",decision:"Решение",question:"Вопрос",idea:"Идея",
    claim:"Заявление",comment:"Замечание",suggestion:"Предложение",message:"Сообщение",document:"Документ",
    transcript:"Стенограмма",excerpt:"Фрагмент",archived:"Архив",deferred:"Отложено",
    delegated:"Передано исполнителю",pending:"В ожидании",capture:"Зафиксировано"};
  const errors = {
    forbidden:"Доступ закрыт. Войдите в пространство заново.",
    owner_required:"Для приёмки нужно выбрать действующего владельца.",
    mvp_unavailable:"Это действие пока недоступно. Можно продолжить работу в карточке.",
    evidence_required:"Опишите, что именно проверено и чем подтверждён результат.",
    invalid_transition:"Измените состояние с учётом текущего этапа работы.",
    key_reused:"С этим номером уже зарегистрирована другая операция. Сверьте историю.",
    source_conflict:"Поручение уже зарегистрировано. Проверьте прежнюю задачу.",
    outcome_unknown:"Не удалось подтвердить сохранение. Проверьте историю перед повтором.",
    storage_unavailable:"Задачи временно недоступны. Сохранение не подтверждено.",
    legacy_changed:"Эту строку уже сверили или обновили. Откройте подборку заново.",
    legacy_policy_conflict:"Сверьте период, статус, паузы и исключения из плана. Выбранный вариант не сохраняет все условия переноса.",
    ambiguous_instant:"В день перевода часов это время пропущено или встречается дважды. Укажите точное время с часовым поясом в чате.",
    legacy_hold:"Действует прежняя пауза или ограничение. Работа и уведомления не возобновлены.",
    prior_author_mismatch:"История операции относится к другой учётной записи. Сверьте автора поручения.",
    no_changes:"Измените хотя бы одно поле.",
    identity_unresolved:"Вход подтверждён, но владелец этой веб-учётки ещё не установлен. Для этого действия нужен подтверждённый пользователь.",
    partial_outstanding:"Укажите полный результат и очистите поле недостающего.",
    select_partial_or_received:"Укажите, получена часть или весь результат.",
    stale_pulse:"Общее состояние изменилось. Обновите карточку перед подтверждением.",
    version_conflict:"Эту запись уже изменили. Введённые значения сохранены в форме. Сверьте версии.",
    registry_read_only:"Запись приостановлена. Текущие данные можно просмотреть.",
    legacy_actor_restricted:"База пока не разрешает эту операцию от вашего имени. Данные не сохранены.",
    obsolete_result:"Редакция устарела. Откройте актуальный результат.",receiver_required:"Действие доступно назначенному принимающему.",
    existing_project:"Найден совпадающий проект.",registration_required:"Файл ещё не зарегистрирован. Связь не создана.",
    permission_unavailable:"Выполнение приостановлено.",publication_withheld:"Доступ отозван. Перед повтором сверьте квитанцию.",
    personal_owner_only:"Личное действие подтверждает его владелец.",cycle:"Получается замкнутая зависимость.",
    terminal:"Работа уже закрыта.",unresolved_conditions:"Остались ожидания или препятствия.",unfinished_children:"Не закрыты обязательные части.",
    review_impact:"Состояние проекта изменилось. Проверьте последствия ещё раз.",return_first:"Сначала верните результат на доработку.",
    not_configured:"Доступ к реестру ещё не настроен.",
    blocked:"Сначала снимите препятствие.",duplicate_period:"Это выполнение уже существует.",no_wait:"Сначала добавьте ожидание.",
    rename_not_enabled:"Переименование ещё не разрешено.",invalid_input:"Проверьте заполнение полей.",binding_changed:"Связь беседы изменилась."};
  const label = v => titles[v] || v || "Не указано";
  const el = (tag, cls, value) => {
    const n = document.createElement(tag); if (cls) n.className=cls;
    if (value !== undefined) n.textContent=String(value); return n;
  };
  const group = (...nodes) => {const n=el("div","e5-row"); n.append(...nodes); return n;};
  const small = t => el("p","e5-muted",t);
  const coverage = () => {
    const note=el("p","e5-coverage","Здесь собраны задачи, созданные в рабочем пространстве. Прежние задачи и напоминания пока ведутся отдельно.");
    note.dataset.e5Coverage="";
    return note;
  };
  const title = t => el("h3","",t);
  const show = (x, ...nodes) => {x.replaceChildren(...nodes);};
  const stamp = x => x ? new Date(x).toLocaleString("ru-RU") : "Не проверено";
  function button(text, fn) {
    const b=el("button","button button-soft",text); b.type="button";
    b.addEventListener("click",fn); return b;
  }
  function link(text, href, cls="text-link") {const a=el("a",cls,text); a.href=href;return a;}
  const href = (kind,id) => "/projects?"+kind+"_id="+encodeURIComponent(id);
  const record = (kind,id,name) => {
    const a=link(name,href(kind,id),"e5-title");
    a.addEventListener("click",()=>{try{history.replaceState({...history.state,e5Focus:a.getAttribute("href")},"");}catch{}});
    return a;
  };
  const block = (name,...nodes) => {const b=el("section","e5-box");b.append(title(name),...nodes);return b;};
  const fold = (text,...nodes) => {const d=el("details");d.append(el("summary","",text),...nodes);return d;};
  const stack = (...nodes) => {const d=el("div");d.append(...nodes);return d;};
  const values = obj => {const dl=el("dl","e5-grid");for(const [k,v] of Object.entries(obj)){
    const row=el("div");row.append(el("dt","",k),el("dd","",v??"Не указано"));dl.append(row);
  }return dl;};
  const issue = (parent,e) => {
    const box=el("div","e5-alert",errors[e.code] || "Нет подтверждённых данных. Обновите состояние.");
    box.setAttribute("role","alert");
    if(e.details?.match) box.append(" ",record("project",e.details.match.project_id,"Открыть найденный проект"));
    if(e.details?.current) {
      const current=e.details.current;
      box.append(small("Текущая версия "+current.rev+" · "+label(current.state)+" · "+(current.title || current.name)),
          link("Сверить в другой вкладке",location.href));
      box.lastChild.target="_blank";box.lastChild.rel="noopener";
    }
    if(e.details?.path) box.append(small(e.details.path.join(" → ")));
    parent.replaceChildren(box);
  };
  async function post(url,body) {
    const r=await fetch(url,{method:"POST",headers:{"Content-Type":"application/json"},credentials:"same-origin",
      cache:"no-store",body:JSON.stringify({...body,csrf})});
    if (r.status===401 || r.status===403) {
      if(root)show(root,small("Доступ закрыт. Войдите в пространство заново."));
      throw {code:"forbidden"};
    }
    if(!r.ok)throw {code:"outcome_unknown"};
    return r.json();
  }
  async function api(op,args={}) {
    const value=await post("/api/workspace/registry",{op,args});
    if(!value.ok)throw {code:value.error,details:value.details};return value.value;
  }
  const uuid = () => crypto.randomUUID();
  let epoch=0, managers=[], people=[], me="", busy=false, provisional=false, ownerVerified=false;
  const owners=()=>managers.filter(m=>m.is_owner===true);
  const person=id=>people.find(x=>x.id===id)?.name || id;
  const manager=id=>managers.find(x=>x.id===id)?.label || id;
  const choices=(xs,k="name")=>Object.fromEntries(xs.map(x=>[x.id,x[k]]));
  function input(id,text,init="",options=null,required=false) {
    const l=el("label","",text), n=el(options && typeof options==="object"?"select":options==="area"?"textarea":"input");
    if(n.tagName==="SELECT") for(const [v,t] of Object.entries(options))n.add(new Option(t,v));
    if(n.tagName==="INPUT")n.type=options||"text";
    n.name=id; n.value=init??"";n.required=required; l.append(n);return l;
  }
  const pick = (id,name,list,init="") => input(id,name,init,{"":"Не выбрано",...list});
  function form(text,controls,fn,reason=true) {
    const f=el("form"),grid=el("div","e5-grid"),status=el("div");status.setAttribute("aria-live","polite");
    grid.append(...controls);f.append(grid);
    if(reason)f.append(input("basis","Основание или комментарий","","text",true));
    const b=el("button","button button-soft",text);b.type="submit";f.append(group(b),status);
    let pending=null,committed=false;
    f.addEventListener("submit",async e=>{
      e.preventDefault();if(busy||committed)return;
      const data=Object.fromEntries(new FormData(f));
      if(pending && JSON.stringify(data)!==pending.data){
        status.textContent="Сначала проверьте исход предыдущего действия. Изменённые данные не отправлены.";return;
      }
      busy=true;b.disabled=true;status.textContent="Проверяем…";
      const token=pending?.key||uuid();
      try{
        const answer=await fn({...data},token,pending!==null);
        pending=null;
        // Keep this form locked between a confirmed write and the actual page change.
        if(mvp&&answer?.operation_id)committed=true;
        if(answer?.id) {
          const item=answer.effect?.created||answer.id;
          if(answer.effect?.created || answer.kind==="project"&&projectId!==item || answer.kind==="task"&&taskId!==item) {
            location.assign(href(answer.effect?.created?"task":answer.kind,item));return;
          }
        }
        await open();
      }catch(err){
        issue(status,err);
        if(err.code==="outcome_unknown" || err.code==="storage_unavailable" || err.code==="publication_withheld" || !err.code) {
          pending={key:token,data:JSON.stringify(data)};
          status.append(small(mvp?"Проверьте операцию с теми же данными. Новая запись при проверке не создаётся.":"Ответ не получен. Повтор с теми же данными проверит прежнюю операцию."));
          b.textContent="Проверить операцию";
        }
      }finally{busy=false;b.disabled=committed;}
    });return f;
  }
  function edit(labelText,op,row,controls,convert,kind=null) {
    const f=form(labelText,controls,async(d,key,pending)=>{
      if(mvp && pending){
        const receipt=await api("operation.get",{operation:op,key});
        if(receipt.operation_id)return receipt;
        throw {code:"outcome_unknown"};
      }
      const args={basis:d.basis,key};delete d.basis;
      args.data=convert?convert(d):d;
      if(row)Object.assign(args,{id:row.id,revision:row.rev});
      if(kind)args.target=kind;
      try{
        const answer=await api(op,args);
        if(mvp&&!answer?.operation_id)throw {code:"outcome_unknown"};
        return answer;
      }
      catch(err){
        if(!err.code||["outcome_unknown","storage_unavailable"].includes(err.code) || (mvp&&err.code==="publication_withheld")){
          const saved=await api("operation.get",{operation:op,key}).catch(failure=>{
            if(mvp && failure.code!=="forbidden")throw {code:"outcome_unknown"};
            throw failure;
          });
          if(saved.operation_id)return saved;
          throw {code:"outcome_unknown"};
        }
        throw err;
      }
    });
    f.dataset.e5Op=op;
    return f;
  }
  const params=new URLSearchParams(location.search);
  const projectId=params.get("project_id"), taskId=params.get("task_id");
  const results=document.body.classList.contains("page-results");
  const historyActions = new Map(Object.entries({
    "task.capture":"Создана задача","task.revise":"Изменена задача","task.transition":"Изменено состояние задачи",
    "task.link":"Изменена связь с проектом","task.assign":"Обновлён состав исполнителей",
    "task.repeat":"Создано повторное поручение","task.reopen":"Задача возобновлена",
    "task.check":"Задача проверена","task.personal":"Подтверждено личное действие",
    "result.submit":"Результат передан на проверку","result.return":"Результат возвращён на доработку",
    "result.accept":"Результат принят","project.create":"Создан проект","project.revise":"Изменён проект",
    "project.archive":"Изменён статус архива","project.direction":"Обновлены направления",
    "project.check":"Состояние проекта проверено","project.transition":"Изменено состояние проекта",
    "part.save":"Изменён этап или модуль","role.confirm":"Подтверждена роль","person.create":"Добавлен участник",
    "plan.hide":"Изменено отображение в плане","series.pause":"Изменён режим повторения",
    "wait.record":"Обновлено ожидание","wait.check":"Проверено ожидание","decision.record":"Добавлена запись",
    "dependency.set":"Обновлены связи","evidence.link":"Добавлен материал","report.save":"Сохранена версия документа",
    "conversation.bind":"Изменена связь с беседой","legacy.resolve":"Уточнена прежняя запись"
  }));
  const channels = new Map(Object.entries({
    workspace_web:"Рабочее пространство",telegram:"Telegram",group:"Групповой чат"
  }));
  const infoRow = (...parts) => small(parts.filter(Boolean).join(" · "));
  function line(item,kind="task"){
    const d=el("div","e5-item");
    d.append(record(kind,item.id,(item.number?"№ "+item.number+" · ":"")+(item.title||item.name)),
      infoRow(item.on_hold?(item.archived?"В архиве":"Остановлено"):label(item.state),item.period,item.current_result?"v"+item.current_result:null,item.due,item.timing?label(item.timing):null,
      item.blocked&&!item.on_hold?"Есть препятствие":null,item.assignees?.join(", ")));
    if(item.next || item.data?.goal)d.append(small(item.next||item.data.goal));
    if(item.current_result&&item.result_summary)d.append(small(item.result_summary));
    if(!mvp && item.legacy_keys?.length)d.append(small("Прежние ключи · "+item.legacy_keys.map(k=>[k.source,k.scope,k.key].join(" / ")).join(", ")));
    if(mvp && kind==="task" && item.responsible)d.append(small("Ответственный — "+person(item.responsible)));
    if(item.on_hold&&!item.archived)d.append(small("Для продолжения требуется отдельное решение"));
    if(item.state==="review")d.append(small("Принимает — "+(manager(item.receiver)||"требуется уточнение")));
    return d;
  }
  const rows=(items,kind)=>items.length?stack(...items.map(r=>line(r,kind))):small("Нет записей");
  function acceptedRow(item){
    // Refuse to present a generic task or an unconfirmed version as an outcome.
    if(item.state!=="done"||item.result_action!=="accept"||
        !Number.isSafeInteger(item.current_result)||item.current_result<=0||!item.decided_at){
      throw new Error("Unconfirmed result");
    }
    const card=el("article","e5-item");
    const detail=item.restricted||!item.result_summary?"Содержание результата недоступно.":item.result_summary;
    card.append(el("p","e5-excerpt",detail),
      infoRow("Версия "+item.current_result,"Принято "+stamp(item.decided_at),
        item.decided_by?managers.find(x=>x.id===item.decided_by)?.label:null),
      record("task",item.id,"Задача № "+item.number+" · "+item.title));
    return card;
  }
  function collection(kind,initial={}) {
    const view=el("div"),entries=el("div"),status=el("div"),f=el("form"),filters=el("div","e5-grid");
    view.dataset.e5List=kind;status.setAttribute("aria-live","polite");
    const isP=kind==="project",isResult=kind==="result",storage="e5:"+(document.body.dataset.workspaceSession||"")+":"+kind+":"+(initial.project||initial.task||initial.state||"all");
    let cached={};try{cached=JSON.parse(sessionStorage.getItem(storage)||"{}");}catch{}
    filters.append(input("q",isP?"Название, цель или ID":isResult?"Текст результата, название, номер или ID задачи":mvp?"Номер, название или ID задачи":"Номер, название, ID или прежний ключ",cached.q||"","search"));
    const states=isP?["unknown","draft","active","paused","completed","cancelled"]:["candidate","accepted","working","waiting","review","done","cancelled"];
    if(!isResult)filters.append(input("state","Состояние",cached.state,{"":"Все",...Object.fromEntries(states.map(s=>[s,label(s)]))}));
    if(isP)filters.append(input("archived","Показывать",cached.archived,{"":"Текущие",yes:"Архив"}));
    if(!isP && !initial.project && !isResult)filters.append(input("standalone","Принадлежность",cached.standalone,{"":"Все задачи",yes:"Без проекта"}));
    if(!isResult&&(!mvp||people.length))filters.append(input("person","Участник",cached.person,{"":"Все",...choices(people)}));
    if(isP&&(!mvp||directions.length))filters.append(input("direction","Направление",cached.direction,{"":"Все",...choices(directions)}));
    const go=el("button","button button-soft","Найти");go.type="submit";
    f.append(filters,group(go));view.append(f,status,entries);
    let seq=0;
    async function refresh(offset=0){
      const token=++seq,raw=Object.fromEntries(new FormData(f)),args={};
      for(const [k,v] of Object.entries(raw))if(v)args[k]=["archived","standalone"].includes(k)?v==="yes":v;
      try{sessionStorage.setItem(storage,JSON.stringify({...raw,offset}));}catch{}
      if(isResult){
        if(args.q?.trim())args.q=args.q.trim();else delete args.q;
        show(entries);
      }
      status.textContent="Загружаем…";
      try {
        const pg=await api(kind+".list",{...args,...initial,limit:20,offset});
        if(token!==seq)return;
        status.textContent="";
        const nav=group();
        if(offset)nav.append(button("Назад",()=>refresh(Math.max(0,offset-20))));
        if(pg.next!=null)nav.append(button("Далее",()=>refresh(pg.next)));
        if(isResult){
          const empty=args.q||offset?"По этому запросу нет принятых результатов.":
            initial.task?"У этой задачи пока нет принятого результата.":"Принятых результатов пока нет.";
          show(entries,pg.items.length?stack(...pg.items.map(acceptedRow)):small(empty),nav);
        }else{
          show(entries,mvp&&!isP&&!pg.items.length?small("В этой выборке задач нет."):rows(pg.items,kind),nav);
        }
        if(token===1 && window.history?.state?.e5Focus){
          const focus=[...entries.querySelectorAll("a")].find(a=>a.getAttribute("href")===history.state.e5Focus);
          if(focus && document.activeElement===document.body)focus.focus();
        }
      }catch(err){if(token===seq){if(mvp||isResult)show(entries);issue(status,err);}}
    }
    f.onsubmit=e=>{e.preventDefault();refresh();};refresh(Number(cached.offset)||0);
    return view;
  }
  let directions=[];
  function makeTask(pid,parent) {
    const fields=[
      input("title","Поручение","","text",true),input("outcome","Ожидаемый результат"),input("criteria","Критерии"),
      input("due","Срок","","date"),input("next","Следующий шаг"),
      ...(mvp&&people.length?[pick("responsible","Ответственный",choices(people)),pick("next_actor","Чей ход",choices(people))]:[]),
      ...(!mvp||owners().length?[input("receiver","Кто принимает","",{"":mvp&&!ownerVerified?"Определить позже":"Автор, если он владелец",...choices(owners(),"label")})]:[]),
      ...(!mvp||ownerVerified?[pick("personal","Чьё личное действие (он же принимает)",choices(owners(),"label"))]:[])
    ];
    const create=edit("Создать задачу","task.capture",null,fields,d=>({
      title:d.title,original:d.title,intent:"direct",projects:pid?[pid]:[],...(parent?{parent}:{}),
      ...(d.personal?{personal:d.personal}:d.receiver?{receiver:d.receiver}:{}),
      ...(d.responsible?{responsible:d.responsible}:{}),...(d.next_actor?{next_actor:d.next_actor}:{}),
      outcome:d.outcome||null,criteria:d.criteria||null,next:d.next||null,due:d.due?{text:d.due}:null
    }));
    const panel=fold(parent?"Добавить подзадачу":"Новая задача",
      ...(mvp?[small(parent?"Подзадача останется связанной с этим поручением.":pid?"Задача будет создана в этом проекте.":"Задача будет создана без проекта."),
        small("Заносите только новые поручения. Сначала проверьте, нет ли такого дела в прежнем списке.")]:[]),create);
    panel.dataset.e5NewTask="";
    return panel;
  }
  const clean=d=>Object.fromEntries(Object.entries(d).filter(([,v])=>v!==""));
  function common(item,k,held=false){
    const materials=stack(), target=item.id;
    function draw(mat){
      const content=mat.items.map(m=>{
        const div=el("div","e5-item"),state=small("");
        div.append(el("strong","",m.original_name||"Без названия"),infoRow(m.source_kind,m.source_status==="needs_ocr"?"Нужно распознавание":m.source_status,
          m.registered?"Зарегистрирован":"Связь из истории",m.occurrence_id),
          button("Проверить оригинал",async()=>{
            try{const r=await api("evidence.open",{kind:k,id:target,occurrence:m.occurrence_id});state.textContent=r.verified?"Оригинал проверен":"Оригинал недоступен";}
            catch(e){issue(state,e);}
          }),button("Читать текст",async()=>{
            async function portion(start) {
              const r=await api("evidence.read",{kind:k,id:target,occurrence:m.occurrence_id,start,length:3000});
              const body=r.text||r.parts?.map(p=>p.text).join("")||"Проверенного текста нет";
              state.append(el("p","e5-excerpt",body));
              if(r.next_offset>start&&!r.eof){
                const next=button("Читать дальше",async()=>{next.remove();try{await portion(r.next_offset);}catch(e){issue(state,e);}});
                state.append(next);
              }
            }
            show(state);try{await portion(0);}catch(e){issue(state,e);}
          }),state);return div;
      });
      materials.append(...content);
      if(mat.next!=null){
        const more=button("Показать ещё",async()=>{try{const next=await api("evidence.list",{kind:k,id:target,offset:mat.next});more.remove();draw(next);}
          catch{more.textContent="Повторить загрузку";}});materials.append(more);
      }
    }
    if(!mvp)draw(item.materials);
    const waits=stack();
    for(const w of item.waits){
      const b=block(w.party+" · "+w.subject,infoRow(label(w.state),w.remaining,w.control?.question || (w.needs_control?"Определить контроль":null)),
        values({"Обещанный срок":w.promised_at?stamp(w.promised_at):null,"Проверка":w.check_at?stamp(w.check_at):null,"Получено":w.received}));
      if(!held&&["open","partial"].includes(w.state))b.append(edit("Обновить ожидание","wait.check",item,[
        input("state","Состояние",w.state,{open:"Открыто",partial:"Получена часть",received:"Получено",cancelled:"Отменить"}),
        input("received","Что получено",w.received),input("remaining","Чего недостаёт",w.remaining),
        input("promised_at","Обещанный срок с часовым поясом",w.promised_at),input("check_at","Следующая проверка с часовым поясом",w.check_at)],d=>({...clean(d),wait:w.id}),k));
      waits.append(b);
    }
    if(!held)waits.append(edit("Добавить ожидание","wait.record",item,[input("party","От кого","","text",true),input("subject","Что ждём","","text",true),
      input("promised_at","Обещанный срок с часовым поясом"),input("check_at","Проверка с часовым поясом")],clean,k));
    const edges=stack();
    for(const e of item.edges){
      const own=e.source_id===target,other=own?e.target_id:e.source_id,kind=own?e.target_kind:e.source_kind;
      edges.append(infoRow(e.condition,e.resolved?"Снято":own?"Условие":"Зависит от этой записи",e.proof),
        kind==="part"?small(other):record(kind,other,other));
      if(own&&!e.resolved)edges.append(edit("Снять условие","dependency.set",item,[input("proof","Подтверждение","","text",true)],d=>({...d,edge:e.id}),k));
    }
    edges.append(edit("Добавить связь","dependency.set",item,[input("kind","Связь","depends",{depends:"Зависит от",related:"Связано"}),
      input("target_kind","Объект","task",{task:"Задача",project:"Проект",part:"Этап или модуль"}),input("target","ID объекта","","text",true),
      input("condition","Условие","","text",true)],null,k));
    const decisions=stack(...item.decisions.map(d=>block(label(d.kind),el("p","",d.body),infoRow(manager(d.author),d.basis,stamp(d.at_time)))));
    decisions.append(edit("Добавить запись","decision.record",item,[input("type","Вид","decision",{decision:"Решение",question:"Вопрос",comment:"Замечание",idea:"Идея",claim:"Заявление",document:"Версия документа",suggestion:"Предложение"}),input("body","Содержание","","area",true),
      pick("refers_to","К какой записи относится",Object.fromEntries(item.decisions.map(d=>[d.id,label(d.kind)+" · "+d.body.slice(0,75)])))],clean,k));
    const hist=stack();
    function events(pg){
      for(const e of pg.items){
        const previous=e.before_value, now=e.after_value?.record;
        const summary=block(historyActions.get(e.op)||"Запись обновлена",
          infoRow(stamp(e.at_time),manager(e.manager),channels.get(e.channel)),
          ...(e.basis?[el("p","",e.basis)]:[]),small("ID события · "+e.id));
        if(now&&previous&&!e.restricted)for(const [k,name] of Object.entries({state:"Состояние",due:"Срок",title:"Название",name:"Название",current_result:"Версия результата",receiver:"Кто принимает",responsible:"Ответственный",next_actor:"Чей ход"})){
          if(previous[k]!==now[k]){
            const fmt=v=>v==null?"не указано":k==="state"?label(v):k==="receiver"?manager(v):["responsible","next_actor"].includes(k)?person(v):v;
            summary.append(small(name+" · "+fmt(previous[k])+" → "+fmt(now[k])));
          }
        }
        if(now&&previous&&!e.restricted)for(const [k,name] of Object.entries({next:"Следующий шаг",progress:"Сделано",blocker:"Препятствие"})){
          const was=previous.data?.[k],is=now.data?.[k];
          if(was!==is)summary.append(small(name+" · "+(was||"не указано")+" → "+(is||"не указано")));
        }
        hist.append(summary);
      }
      if(pg.next!=null){const more=button("Ранее",async()=>{try{const pg2=await api("history",{kind:k,id:target,offset:pg.next});more.remove();events(pg2);}catch{more.textContent="Повторить";}});hist.append(more);}
    }
    events(item.history);
    const historyPanel=fold("История",hist);historyPanel.dataset.e5History="";
    return [fold("Ожидания",waits),...(!mvp?[fold("Материалы · "+item.materials.visible,materials,edit("Связать файл","evidence.link",item,
      [input("occurrence","Идентификатор файла в каталоге","","text",true)],null,k))]:[]),fold("Зависимости и связи",edges),fold("Решения и вопросы",decisions),historyPanel];
  }
  function project(p){
    const pulse=p.pulse, d=p.data, top=el("div","e5-grid");
    top.append(block("Нужно решение", ...pulse.questions.map(q=>block(q.body,small(q.basis))),rows(pulse.review)),
      block("Доступные действия",rows([...pulse.dated,...pulse.available])),
      block("Ожидания и препятствия",...pulse.waits.map(w=>small(w.party+" · "+w.subject)),...pulse.dependencies.map(e=>small(e.condition)),rows(pulse.waiting)));
    const main=stack(...p.parts.map(x=>block(x.title,infoRow(label(x.kind),label(x.state),person(x.responsible),x.id),
      values({"Вход":x.details.entry,"Контрольная точка":x.details.checkpoint,"Выход":x.details.exit,"Итог":x.details.outcome}),
      edit("Изменить этап","part.save",p,[input("state","Состояние",x.state,{planned:"Запланирован",active:"Активен",paused:"На паузе",completed:"Завершён",cancelled:"Отменён"}),
        input("outcome","Результат",x.details.outcome)],v=>({...x.details,...clean(v),part:x.id,title:x.title,kind:x.kind,responsible:x.responsible})))));
    main.append(edit("Добавить","part.save",p,[input("kind","Раздел","stage",{stage:"Этап",module:"Модуль"}),input("title","Название","","text",true),
        input("entry","Условие входа"),input("checkpoint","Контрольная точка"),input("exit","Условие выхода"),
        pick("responsible","Ответственный",choices(people))],v=>({...clean(v),state:"planned"})));
    const actors=stack(...p.roles.map(r=>block(r.name,infoRow(r.role,r.responsibility),small(r.basis))));
    if(!mvp||people.length)actors.append(edit("Закрепить роль","role.confirm",p,[input("person","Человек",null,choices(people),true),input("role","Роль","","text",true),input("responsibility","За что отвечает","","text",true)]));
    actors.append(edit("Добавить человека","person.create",null,[input("name","Имя","","text",true)]));
    const states={unknown:["draft","active","paused","completed","cancelled"],draft:["active","cancelled"],active:["paused","completed","cancelled"],
      paused:["active","completed","cancelled"],completed:["active"],cancelled:["active"]};
    const lifecycle=stack(infoRow("Открытые работы",pulse.counts.available+pulse.counts.dated+pulse.counts.waiting+pulse.counts.review,
      "Ожидания",String(pulse.waits.length),"Зависимости",String(pulse.dependencies.length)),small("Общие задачи сохранятся во всех связанных проектах."));
    if(!p.archived)lifecycle.append(edit("Изменить состояние","project.transition",p,[
      input("state","Новое состояние","",{"":"Выберите",...Object.fromEntries(states[p.state].map(k=>[k,label(k)]))},true),
      input("conclusion","Итог при завершении"),input("disposition","Что сделать с открытыми обязательствами")],v=>({...clean(v),impact_revision:pulse.revision})));
    lifecycle.append(edit(p.archived?"Извлечь из архива":"В архив","project.archive",p,[],()=>({archived:!p.archived})),
      edit("Подтвердить актуальность","project.check",p,[],()=>({impact_revision:pulse.revision})));
    const chats=mvp?null:stack(...p.conversations.map((c,i)=>link("Продолжить беседу "+(i+1),"/chat?conversation_id="+encodeURIComponent(c.conversation_id))));
    const docs=stack(),formats=["ТЗ","Повестка","Итог","Поручение","Запрос обратной связи"];
    const prepare=input("format","Тип документа","Итог",Object.fromEntries(formats.map(n=>[n,n])));
    const draft=stack();
    docs.append(prepare,button("Подготовить по решениям",async()=>{
      const format=prepare.querySelector("select").value;
      try{
        const doc=await api("report.prepare",{project:p.id,format});
        show(draft,small("Редакция проекта "+doc.revision+". Документ останется в проекте."),
         edit("Сохранить версию","report.save",p,[input("body","Черновик",doc.body,"area",true)],
         v=>({...v,format,source_revision:doc.revision})));
      }catch(e){issue(draft,e);}
    }),draft);
    for (const ed of p.editions||[]){
      const feedback=p.decisions.filter(a=>a.refers_to===ed.document_id&&a.kind!=="document");
      docs.append(fold(ed.format+" v"+ed.version+" · "+stamp(ed.at_time),
         small("По версии проекта "+ed.source_revision+" · "+ed.document_id),el("p","e5-excerpt",ed.body),
         ...feedback.map(r=>block(label(r.kind),small(r.body),small(r.basis))),
         edit("Зафиксировать отзыв","decision.record",p,[input("type","Вид","comment",{comment:"Замечание",question:"Вопрос",suggestion:"Предложение"}),
             input("body","Отзыв к этой версии","","area",true)],v=>({...v,refers_to:ed.document_id}),"project")));
    }
    if(!mvp)chats.append(form("Начать беседу по проекту",[],async(_,key)=>{
      const r=await post("/api/workspace/conversations",{request_id:key});
      const cid=r.conversation.conversation_id;
      await api("conversation.bind",{key,basis:"Новая беседа из карточки",data:{conversation:cid,project:p.id,revision:0}});
      location.assign("/chat?conversation_id="+encodeURIComponent(cid));
    },false));
    return [group(link("Все проекты","/projects"),small(label(p.state)+(p.archived?" · Архив":""))),el("h2","",p.name),
      infoRow(label(p.kind),p.directions.map(x=>x.name+(x.main?" (основное)":"")).join(", "),p.id),
      values({"Цель":d.goal,"Ожидаемый итог":d.outcome,"Критерии":d.criteria,"Активные этапы":pulse.stages.map(x=>x.title).join(", ")||null,
        "Кто отвечает":p.roles.map(x=>x.name+" · "+x.responsibility).join(", ")||null,"Состояние проверено":stamp(p.checked_at)}),
      ...(mvp?[makeTask(p.id)]:[]),title("Пульс"),infoRow("Версия "+pulse.revision,"Выполнено "+pulse.counts.done,
        pulse.freshness?.assembled?"Собрано "+stamp(pulse.freshness.assembled):null,
        pulse.freshness?.verified_after_last_change?"Проверено":p.checked_at?"Есть изменения после сверки":"Требуется сверка"),
      top,fold("Выполнено",rows(pulse.done)),...(pulse.archived?.length?[fold("Архив задач",rows(pulse.archived))]:[]),...(!mvp?[chats]:[]),
      fold("Параметры проекта",edit("Сохранить","project.revise",p,[...(!mvp?[input("name","Название",p.name,"text",true)]:[]),input("kind","Тип",p.kind,{"":"Не выбран",finite:"Конечный",ongoing:"Постоянный"}),
        input("goal","Цель",d.goal),input("outcome","Результат",d.outcome),input("criteria","Критерии",d.criteria),input("constraints","Ограничения",d.constraints),
        input("alias","Добавить вариант названия")],v=>{if(mvp||v.name===p.name)delete v.name;return {...clean(v),goal:v.goal||null,outcome:v.outcome||null,criteria:v.criteria||null,constraints:v.constraints||null};}),
        edit("Добавить направление","project.direction",p,[input("name","Направление","","text",true),input("main","Вид","no",{no:"Дополнительное",yes:"Основное"})],v=>({...v,main:v.main==="yes"}))),
      fold("Состояние и архив",lifecycle),fold("Этапы и модули",main),fold("Участники",actors),title("Задачи проекта"),
      ...(!mvp?[makeTask(p.id)]:[]),collection("task",{project:p.id}),fold("Документы и обратная связь",docs),...common(p,"project")];
  }
  function taskChanges(t,fields) {
    // Limit a date edit to the intended change; in particular, keep the old time zone
    // and responsible person intact if those controls did not change.
    const delta={};
    for (const [k,v] of Object.entries(fields)){
      const old=t[k]??t.data?.[k]??"";
      if((!v && old && ["responsible","next_actor"].includes(k) && !people.some(p=>p.id===old)) ||
         (!v && old && k==="receiver" && !managers.some(p=>p.id===old && p.is_owner)))continue;
      if(String(old)===v)continue;
      const precision=t.due_at?{keep_time:true}:t.due_info?.zone?{zone:t.due_info.zone}:{};
      delta[k]=v===""?null:k==="due"?{text:v,...precision}:v;
    }
    if(!Object.keys(delta).length)throw {code:"no_changes"};
    return delta;
  }
  const transferActions={new:"Перенесено",linked:"Связано",copies:"Подтверждённая копия",updated:"Обновлено",review:"Нужна сверка"};
  const transferReasons={
    unknown_author:"Автор пока неизвестен",unknown_manager:"Нет подтверждённого соответствия",
    missing_author:"Не указан автор",unknown_state:"Нужно уточнить состояние",
    manual_resolution:"Решение управляющего",version_conflict:"Версии различаются",
    unknown_project:"Нужно уточнить проект",newer_e5:"В реестре есть более свежая правка",
    duplicate_key:"В источнике несколько записей с одним ключом",
    contradictory_key:"В источнике несовместимые версии одной записи",
    unknown_plan_manager:"Уточните, к чьему плану относится правило",
    existing_proof_conflict:"Указанный ID не подтверждён сведениями источника",
    conflict:"У источника и реестра различаются подтверждённые сведения",
    stale_source:"Версия источника устарела или не датирована",
    missing_stable_id:"В источнике нет постоянного ID",oversized_id:"У источника слишком длинный ID",
    unconfirmed_copy:"Нужно подтвердить исходную запись",unconfirmed_zone:"Не указан часовой пояс",
    incomplete_series:"Нужно уточнить серию и период",period_conflict:"Период уже занят",
    series_conflict:"У серии разные правила",unique_key:"Уникальный ключ источника",
    unique_event:"Подтверждённое событие",newer_source_version:"Новая версия источника",
    approved_copy:"Подтверждённая копия",approved_uuid:"Проверенный UUID",event_period:"Общее событие и период",
    unknown_assignee:"Нужно уточнить исполнителя",unknown_receiver:"Нужно уточнить принимающего",
    dependency_cycle:"Обнаружена циклическая зависимость",unchanged:"Без изменений"
  };
  function transferInfo(r){
    const s=r.summary||{};
    const view=stack(infoRow(transferActions[r.disposition],r.version?"Версия источника "+r.version:null,
      "Редакция "+r.rev,r.at_time?stamp(r.at_time):null),
      values({"Название при переносе":s.title,"Состояние":label(s.state),"Срок":[s.due_at||s.due,s.zone].filter(Boolean).join(" · ")||null,"Период":s.period,
      "Автор в источнике":s.author?manager(s.author):null}));
    if(s.goal||s.next_step)view.append(values({"Цель":s.goal,"Следующий шаг":s.next_step}));
    if(s.series_id)view.append(small("Серия · "+s.series_id));
    if(s.original_key&&r.key&&s.original_key!==r.key)view.append(small("Ключ карты · "+r.key));
    if(s.my_hidden_dates?.length)view.append(small("Исключено из вашего плана на "+s.my_hidden_dates.join(", ")));
    if(s.history_count){
      const points=s.timeline||[];
      view.append(small("Записей в исходной истории · "+s.history_count+" · распознанных событий показано "+points.length));
      for(const row of points)view.append(infoRow(row.at,label(row.state)));
    }
    if(s.paused||s.archived||s.manual_only)view.append(small(s.archived?"В архиве":"Остановлено · не возобновлять автоматически"));
    if(r.reason)view.append(small(transferReasons[r.reason]||"Основание сверки · "+r.reason));
    if(r.basis)view.append(small(r.basis));
    for(const id of Array.isArray(s.projects)?s.projects:[])view.append(record("project",id,"Проект · "+id));
    return view;
  }
  function transferHistory(item){
    const list=stack(), panel=fold("Редакции источника",list);
    let loaded=false;
    async function more(offset=0){
      const loading=small("Загружаем…");list.append(loading);
      try{
        const page=await api("legacy.history",{id:item.id,offset,limit:10});
        loading.remove();
        if(!page.items.length)list.append(small("Нет видимых редакций."));
        for(const rev of page.items)list.append(transferInfo(rev),small("SHA-256 · "+rev.digest));
        if(page.next!=null){
          const next=button("Предыдущие редакции",()=>{next.remove();more(page.next);});list.append(next);
        }
      }catch(e){issue(list,e);loaded=false;}
    }
    panel.addEventListener("toggle",()=>{if(panel.open&&!loaded){loaded=true;show(list);more();}});
    return panel;
  }
  function sourceName(r){return [r.source,r.scope,r.summary?.original_key||r.key].join(" / ");}
  function legacyCard(t,meta) {
    if(!t.legacy?.items?.length&&!Object.keys(meta).length)return [];
    const panel=block("Происхождение задачи");
    panel.dataset.e5Legacy="";
    if(meta.archived||meta.paused||meta.manual_only)panel.append(small(meta.archived?"Архивная запись. Работа не возобновлялась.":"Сохранена прежняя пауза. Исполнение и повторы остановлены."));
    if(meta.silenced)panel.append(small("Старые напоминания не отправляются."));
    if(meta.split_from)panel.append(small("Кандидата выделил "+manager(t.author)+". Автор прежнего поручения указан в источнике, если он известен."));
    if(meta.hidden_for_me)panel.append(small("Исключено из вашего плана. Общий статус не изменён."));
    if(meta.my_plan_filter){
      const p=meta.my_plan_filter;
      if(p.only_dates)panel.append(small("В вашем плане только в указанные дни · "+(p.only_dates.join(", ")||"дни не указаны")));
      if(p.suppressed_until)panel.append(small("Скрыто до "+p.suppressed_until+" включительно"));
      if(p.visibility==="hidden"||p.daily_brief_include===false)panel.append(small("Скрыто из вашего ежедневного плана."));
    }
    if(t.state==="done" && !t.results.some(x=>x.action==="accept"))panel.append(small("Завершено в прежней системе. Приёмка владельцем не подтверждена."));
    function append(page){
      for(const row of page.items){
        const source=fold(sourceName(row),transferInfo(row),small("Запуск · "+row.run_id),small("SHA-256 · "+row.digest),transferHistory(row));
        if(row.disposition==="review")source.append(link("К сверке переноса","/projects#review"));
        panel.append(source);
      }
      if(page.next!=null){
        const more=button("Другие источники",async()=>{
          more.disabled=true;
          try{const pg=await api("legacy.lookup",{task:t.id,offset:page.next,limit:10});more.remove();append(pg);}
          catch{more.disabled=false;more.textContent="Повторить загрузку";}
        });panel.append(more);
      }
    }
    if(t.legacy)append(t.legacy);
    return [panel];
  }
  function resolveForms(row){
    const titleText=row.summary?.title||"", suggested=row.task_id||titleText;
    const search=el("form"), q=input("lookup","Задача в реестре",suggested,"search",true);
    const find=el("button","button button-soft","Искать задачу");find.type="submit";
    const matches=stack(),selection=stack();let seq=0;
    search.append(q,group(find));
    const select=t=>{
      const target={task:t.id,task_revision:t.rev};
      const linked=edit("Связать с задачей","legacy.resolve",row,[],()=>({action:"link",...target}));
      const compare=block("Вы выбрали № "+t.number,line(t),small(t.id+" · редакция "+t.rev),
        small("При связывании поля действующей задачи сохранятся."),linked);
      if(!["done","cancelled"].includes(t.state)){
        compare.append(fold("Уточнить действующую задачу",
          edit("Уточнить и связать","legacy.resolve",row,[input("title","Название",t.title,"text",true),
            input("due","Срок",t.due,"date"),input("next","Дальше",t.next)],
            v=>({action:"clarify",...target,changes:taskChanges(t,v)}))));
      }
      show(selection,compare);compare.querySelector("input").focus();
    };
    async function load(offset=0){
      const token=++seq, term=q.querySelector("input").value.trim();
      show(selection);show(matches,small("Загружаем…"));
      if(!term){show(matches,small("Введите название, номер или ID задачи."));return;}
      try{
        const pg=await api("task.list",{q:term,offset,limit:5});
        if(token!==seq)return;
        show(matches);
        for(const t of pg.items)matches.append(line(t),button("Выбрать № "+t.number,()=>select(t)));
        if(!pg.items.length)matches.append(small("Совпадений нет. Проверьте другой ключ или название."));
        if(offset)matches.append(button("Назад",()=>load(Math.max(0,offset-5))));
        if(pg.next!=null)matches.append(button("Далее",()=>load(pg.next)));
      }catch(e){if(token===seq)issue(matches,e);}
    }
    q.querySelector("input").addEventListener("input",()=>{seq++;show(matches);show(selection);});
    search.onsubmit=e=>{e.preventDefault();load();};
    const split=fold("Выделить отдельную задачу",
      small("Создастся кандидат. Он останется без исполнения до отдельного решения. Условия исходной записи сохранятся."),
      edit("Создать кандидата и связать","legacy.resolve",row,[input("title","Название",titleText,"text",true),
        input("original","Формулировка поручения",titleText,"area",true),input("due","Срок",row.summary?.due,"date")],
        v=>({action:"split",title:v.title,original:v.original,...(v.due===(row.summary?.due||"")?{}:
          {due:v.due?{text:v.due,...(row.summary?.zone?{zone:row.summary.zone}:{})}:null})})));
    return fold("Сопоставить или разделить",search,matches,selection,split);
  }
  function reviewList(){
    const view=stack(), f=el("form"), status=small(""), entries=stack();
    view.dataset.e5Review="";status.setAttribute("aria-live","polite");
    let seq=0;
    const find=el("button","button button-soft","Показать");find.type="submit";
    f.append(input("q","Прежний ключ, название или ID","","search"),
      input("risk","Что показать","",{"":"Все спорные записи",active:"Только возможные открытые обязательства"}),group(find));
    view.append(title("Сверка переноса"),small("Здесь видны записи, для которых не определено однозначное соответствие. Сначала проверьте открытые обязательства."),f,status,entries);
    if(provisional)view.append(small(errors.identity_unresolved));
    async function load(offset=0){
      const token=++seq, {q,risk}=Object.fromEntries(new FormData(f));
      status.textContent="Загружаем…";show(entries);
      try{
        const pg=await api("legacy.review",{...(q.trim()?{q:q.trim()}:{}),...(risk?{active_risk:true}:{}),limit:10,offset});
        if(token!==seq)return;
        if(!pg.available){status.textContent="Сведения о переносе пока недоступны.";return;}
        status.textContent=pg.total?"Доступно для сверки · "+pg.total+" · возможных обязательств "+pg.active:"Спорных записей по выборке нет.";
        for(const row of pg.items){
          const item=block(row.summary?.title||"Название не указано",small(sourceName(row)));
          item.dataset.e5Entry=row.id;
          if(row.active_risk)item.append(el("p","e5-alert","Возможно открытое обязательство"));
          item.append(transferInfo(row),transferHistory(row));
          if(row.task_id)item.append(record("task",row.task_id,"Посмотреть связанную задачу"));
          if(!provisional)item.append(resolveForms(row));
          entries.append(item);
        }
        if(offset)entries.append(button("Назад",()=>load(Math.max(0,offset-10))));
        if(pg.next!=null)entries.append(button("Далее",()=>load(pg.next)));
      }catch(e){if(token===seq)issue(status,e);}
    }
    f.onsubmit=e=>{e.preventDefault();load();};load();return view;
  }
  function task(t){
    const meta=t.data.legacy||{}, held=meta.paused||meta.manual_only||meta.archived;
    const d=t.data, assignees=stack(...t.assignments.map(x=>block(x.name,infoRow(x.contribution,label(x.state),x.waiting,x.delivered))));
    if(!held&&(!mvp||people.length))assignees.append(edit("Сохранить вклад","task.assign",t,[input("person","Исполнитель","",choices(people),true),input("contribution","Вклад","","text",true),
      input("state","Состояние","assigned",{assigned:"Назначено",working:"В работе",waiting:"Ждём",delivered:"Передано",removed:"Снять"}),
      input("waiting","Ожидание"),input("delivered","Что передано")],clean));
    const withheld=x=>mvp&&(!x?.evidence?.text||x.evidence.restricted||x.evidence.occurrence);
    const versions=stack(...t.results.map(x=>block("Версия "+x.version+" · "+(x.action?label(x.action):t.state==="review"&&t.current_result===x.version?"Ожидает проверки":"Нет подтверждения приёмки"),
      ...(withheld(x)?[small("Материал для проверки недоступен.")]:[el("p","",x.summary),values({"Основание":x.evidence.restricted?"Материал недоступен":x.evidence.text||x.evidence.occurrence,"Ограничения":x.limitations,"Критерии":x.criteria?.criteria,
        "Кто передал":x.via_hermes?"Hermes":manager(x.author),"Решение":x.basis,"Кто принял решение":manager(x.decided_by)})]))));
    if(t.state==="review"&&!held){
      versions.append(small("Принимающий — "+(manager(t.receiver)||"нужно определить")));
      if(mvp&&(!ownerVerified||t.receiver!==me))versions.append(small("Принять или вернуть результат может назначенный владелец после подтверждения личности."));
      if(t.receiver===me&&(!mvp||ownerVerified)&&!withheld(t.results.find(x=>x.version===t.current_result)))for(const [op,text] of [["accept","Принять"],["return","Вернуть на доработку"]])
        versions.append(edit(text+" v"+t.current_result,"result."+op,t,[],()=>({version:t.current_result})));
    }
    const closed=["done","cancelled"].includes(t.state);
    const changes=stack(),states={candidate:["accepted","cancelled"],accepted:["working","waiting","cancelled"],working:["waiting","cancelled"],waiting:["working","cancelled"],review:["cancelled"]};
    if(!closed){
      if(!held&&t.state!=="candidate")versions.append(fold("Передать результат",edit("На проверку","result.submit",t,[
        input("summary","Результат","","area",true),input("text","Доказательство","","area",true),
        ...(!mvp?[pick("file","Подтвердить связанным материалом",Object.fromEntries(t.materials.items.filter(x=>x.sha256).map(x=>[x.occurrence_id,x.original_name+" · "+x.occurrence_id.slice(0,8)])))]:[]),
        input("limitations","Ограничения")],
        v=>({summary:v.summary,evidence:{text:v.text,...(!mvp&&v.file?{occurrence:v.file,sha256:t.materials.items.find(m=>m.occurrence_id===v.file).sha256}:{})},...(v.limitations?{limitations:v.limitations}:{})}))));
      if(!held&&t.personal===me&&(!mvp||ownerVerified)&&t.state!=="review")versions.append(edit("Подтвердить личное действие","task.personal",t,[input("text","Что я сделал","","area",true)],v=>({summary:v.text,evidence:v})));
      changes.append(edit("Сохранить","task.revise",t,[input("title","Название",t.title,"text",true),
        ...(t.state==="review"?[]:[input("outcome","Результат",d.outcome),input("criteria","Критерии",d.criteria)]),
        input("next","Дальше",d.next),input("progress","Сделано",d.progress),input("blocker","Препятствие",d.blocker),
        input("due","Срок",t.due,"date"),...(!mvp||people.length?[pick("responsible","Ответственный",choices(people),t.responsible),
        pick("next_actor","Чей ход",choices(people),t.next_actor)]:[]),...(!t.personal&&(!mvp||owners().length)?[pick("receiver","Кто принимает",choices(owners(),"label"),t.receiver)]:[])],
        v=>taskChanges(t,v)));
      if(!held)changes.append(edit("Изменить состояние","task.transition",t,[input("state","Состояние","",{"":"Выберите",...Object.fromEntries(states[t.state].map(s=>[s,label(s)]))},true)]));
    }else if(!held)changes.append(edit("Возобновить по новому основанию","task.reopen",t,[input("next","Следующий шаг","","text",true)]));
    const links=stack(...t.projects.map(x=>group(record("project",x.project_id,x.name),
      fold("Отвязать",edit("Отвязать","task.link",t,[],()=>({project:x.project_id,active:false}))))));
    links.append(edit("Связать с проектом","task.link",t,[input("project","ID проекта","","text",true),input("stage","ID этапа"),input("module","ID модуля")],clean));
    const editPanel=fold("Параметры и состояние",changes);editPanel.dataset.e5EditTask="";
    return [group(link("Все задачи","/projects#tasks"),small("№ "+t.number+" · "+(held?(meta.archived?"В архиве":"Остановлено"):label(t.state)))),el("h2","",t.title),
      infoRow(t.period,t.id,"Редакция "+t.rev),...(t.previous?[record("task",t.previous,"Прошлое выполнение")]:[]),
      values({"Поручение":t.original,"Автор":manager(t.author),"Ожидаемый итог":d.outcome,"Критерии":d.criteria,"Срок":t.due_at?[t.due_at,t.due_info?.zone].filter(Boolean).join(" · "):t.due,
        "Ответственный":person(t.responsible),"Чей ход":person(t.next_actor),"Следующий шаг":d.next,"Препятствие":d.blocker,"Сделано":d.progress}),
      ...(t.timing?[small(label(t.timing))]:[]),...(mvp?[editPanel]:legacyCard(t,meta)),title("Результаты и приёмка"),versions,...(!mvp?[editPanel]:[]),fold("Исполнители",assignees),
      fold("Проекты",links),fold("Состав",...(t.parent?[record("task",t.parent,"Основная задача")]:[]),rows(t.children),...(!held?[makeTask(null,t.id)]:[])),
      ...common(t,"task",held),...(!held?[fold("Повторить",edit("Новое выполнение","task.repeat",t,[input("period","Период для серии"),input("rule","Правило новой серии"),input("due","Срок","","date")],v=>({...clean(v),due:v.due?{text:v.due}:null})))]:[])];
  }
  async function open(){
    if(!root)return;
    const token=++epoch;
    try{
      async function optional(op){
        try{return await api(op,{limit:100});}
        catch(e){
          if(!mvp||(e.code&&!["storage_unavailable","mvp_unavailable","outcome_unknown","not_configured"].includes(e.code)))throw e;
          return {items:[],missing:true};
        }
      }
      const [m,a,dirs]=await Promise.all([api("manager.list"),results?{items:[]}:optional("person.list"),
        results?{items:[]}:optional("direction.list")]);
      if(token!==epoch)return;
      managers=[...m.items,...(m.web_authors||[])];me=m.self;provisional=!!m.provisional;people=a.items;directions=dirs.items;
      ownerVerified=m.provisional===false&&m.items.some(x=>x.id===me&&x.is_owner===true);
      const render=(...nodes)=>show(root,...(mvp&&!results?[coverage()]:[]),
        ...(a.missing?[small("Справочник исполнителей временно недоступен. Назначения сохраняются.")]:[]),
        ...(dirs.missing?[small("Фильтр по направлениям временно недоступен.")]:[]),...nodes);
      if(results){
        if(taskId)render(link("Все результаты","/results"),collection("result",{task:taskId}));
        else render(collection("result"));
      }else if(projectId||taskId){
        const row=await api(projectId?"project.get":"task.get",{id:projectId||taskId});
        if(token!==epoch)return;render(...(projectId?project(row):task(row)));
      }else{
        const tasks=location.hash==="#tasks"||(mvp&&location.hash==="#review");
        const nav=group(link("Проекты","/projects"),link("Все задачи","/projects#tasks"));
        if(mvp){render(nav,...(tasks?[makeTask(null)]:[]),collection(tasks?"task":"project"));return;}
        nav.append(link("Сверка переноса","/projects#review"));
        if(location.hash==="#review"){show(root,nav,reviewList());return;}
        show(root,nav,
          tasks?makeTask(null):fold("Новый проект",edit("Создать проект","project.create",null,[input("name","Название","","text",true),input("kind","Тип","finite",{finite:"Конечный",ongoing:"Постоянный"}),input("goal","Цель"),input("outcome","Итог"),input("criteria","Критерии")],clean)),
          collection(tasks?"task":"project"));
      }
    }catch(e){if(token===epoch){issue(root,e);if(mvp&&!results)root.prepend(coverage());root.append(button("Обновить",open));}}
  }
  if(root){window.addEventListener("hashchange",open);open();}
  if(home){
    const chat=document.querySelector(".home-cards"), note=document.querySelector(".connection-note");
    const box=el("div","home-cards e5");box.dataset.e5Home="";box.hidden=true;chat.after(box);
    const status=el("div"), labels={decision:"Нужно решение",next:"Мой следующий ход",running:"Hermes выполняет",waiting:"Ждём",results:"Результаты"};
    let seq=0;
    async function select(flag){
      const token=++seq;
      chat.hidden=flag;box.hidden=!flag;if(note)note.hidden=flag;
      web.setAttribute("aria-pressed",String(!flag));registry.setAttribute("aria-pressed",String(flag));status.textContent="";
      if(mvp)show(box,coverage());
      if(!flag)return;
      status.textContent="Загружаем…";
      try{
        const data=await api("home");
        if(token!==seq)return;
        status.textContent="Данные проектов получены "+stamp(new Date());
        show(box,...(mvp?[coverage()]:[]),...Object.entries(labels).map(([k,name])=>{
          const g=data[k];return block(name+" · "+g.count,...g.items.map(r=>k==="results"?acceptedRow(r):k==="waiting"?record(r.task_id?"task":"project",r.task_id||r.project_id,r.party+" · "+r.subject):line(r)));
        }));
      }catch{if(token===seq)status.textContent=mvp?"Не удалось загрузить данные проектов.":"Данные проектов недоступны. Прежняя выборка могла устареть.";}
    }
    const web=button("Веб-чат",()=>select(false)),registry=button("Проекты",()=>select(true));
    home.append(web,registry,status);home.hidden=false;select(false);
  }
  if(chatRoot&&!mvp){
    const badge=el("a","e5-badge");badge.hidden=true;chatRoot.parentNode.before(badge);
    async function context(){
      const cid=documentChat;badge.hidden=true;if(!cid)return;
      try{const p=await api("conversation.get",{id:cid});if(cid===documentChat&&p.project_id){
        badge.textContent="Проект · "+p.name;badge.href=href("project",p.project_id);badge.hidden=false;
      }}catch{badge.hidden=true;}
    }
    document.addEventListener("workspace-chat-selected",context);context();
  }
})();

