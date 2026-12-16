/* Apply the preference before styles paint. Storage belongs to this browser and origin. */
(() => {
  "use strict";
  const key = "hermes_ext.desk.theme";
  const themes = ["system", "light", "dark", "purple", "ocean", "forest"];
  const os = window.matchMedia("(prefers-color-scheme: dark)");
  let choice;

  function apply(value) {
    choice = value === "reference-purple" ? "purple" : themes.includes(value) ? value : "system";
    document.documentElement.dataset.theme = choice === "system" ? (os.matches ? "dark" : "light") : choice;
    document.querySelectorAll('input[name="workspace-theme"]').forEach(input => {
      input.checked = input.value === choice;
    });
  }

  function restore() {
    try { apply(localStorage.getItem(key)); }
    catch { apply(choice); }
  }

  restore();
  document.addEventListener("DOMContentLoaded", () => apply(choice), {once: true});
  document.addEventListener("change", event => {
    const input = event.target;
    if (!input.matches('input[name="workspace-theme"]') || !themes.includes(input.value)) return;
    apply(input.value);
    try { localStorage.setItem(key, choice); } catch { /* Usable for this page in private storage mode. */ }
  });
  os.addEventListener("change", () => { if (choice === "system") apply(choice); });
  window.addEventListener("storage", event => {
    if (event.key === key || event.key === null) restore();
  });
  window.addEventListener("pageshow", event => { if (event.persisted) restore(); });
})();
