/* HermesExt Task01: native Hermes Dashboard SDK 1.x slot; no API/data access. */
(() => {
  "use strict";
  const sdk = window.__HERMES_PLUGIN_SDK__;
  const registry = window.__HERMES_PLUGINS__;
  if (!sdk || !registry || !/^1\./u.test(sdk.sdkVersion) ||
      typeof registry.registerSlot !== "function") {
    console.error("HermesExt: несовместимая версия расширений Dashboard.");
    return;
  }
  const allowed = ["__HC_WEB_HOST__", "www.__HC_WEB_HOST__"];
  if (window.location.protocol !== "https:" || !allowed.includes(window.location.hostname)) {
    console.error("HermesExt: неизвестный адрес исходного пульта.");
    return;
  }
  const source = window.location.origin;
  const destination = new URL("https://__HC_WEB_HOST__/auth/start");
  // The explicit origin port is retained for private test installations.
  // The receiving server validates the entire issuer origin independently.
  destination.port = window.location.port;
  destination.searchParams.set("source", source);
  function WorkspaceLink() {
    return sdk.React.createElement("div", { className: "hermes_ext-desk-link-row" },
      sdk.React.createElement("a", {
        className: "hermes_ext-desk-link",
        href: destination.href,
        "data-testid": "desk-workspace-link",
      }, "Рабочее пространство Пользователь", sdk.React.createElement("span", {
        "aria-hidden": "true", className: "hermes_ext-desk-arrow",
      }, "↗")));
  }
  registry.register("hermes_ext-desk", WorkspaceLink);
  registry.registerSlot("hermes_ext-desk", "header-banner", WorkspaceLink);
})();
