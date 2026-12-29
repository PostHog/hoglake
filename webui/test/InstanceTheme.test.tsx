import { act, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { applyColorTheme } from "../src/lib/theme";
import { jsonResponse, mockFetch, renderApp } from "./helpers";

beforeEach(() => {
  window.localStorage.clear();
  document.cookie = "hoglake-color-theme=; path=/; max-age=0";
  delete document.documentElement.dataset.theme;
  delete document.documentElement.dataset.colorTheme;
  // jsdom's own matchMedia reports a light preference; start from a dark OS.
  vi.stubGlobal("matchMedia", () => ({ matches: false }));
});

function instance(theme?: string, status = 200) {
  return mockFetch((url) => {
    if (url === "/v1/info") return jsonResponse({ ui_theme: theme, name: "test-instance" }, status);
    if (url === "/v1/catalogs") return jsonResponse([]);
    return undefined;
  });
}

describe("instance color theme", () => {
  it("keeps the configured palette when the user changes display mode", async () => {
    instance("catppuccin");
    renderApp("/");
    await waitFor(() => expect(document.documentElement.dataset.colorTheme).toBe("catppuccin"));
    const user = userEvent.setup();
    await user.click(screen.getByRole("button", { name: "Switch to light mode" }));
    expect(document.documentElement.dataset.theme).toBe("light");
    expect(document.documentElement.dataset.colorTheme).toBe("catppuccin");
    expect(window.localStorage.getItem("hoglake-theme")).toBe("light");
    await user.click(screen.getByRole("button", { name: "Switch to dark mode" }));
    expect(document.documentElement.dataset.theme).toBe("dark");
    expect(document.documentElement.dataset.colorTheme).toBe("catppuccin");
  });

  it.each([undefined, "unavailable", ""])("uses default colors for %s", async (theme) => {
    applyColorTheme("nord");
    instance(theme);
    renderApp("/");
    await screen.findByText("test-instance");
    expect(document.documentElement.dataset.colorTheme).toBeUndefined();
  });

  it("lets a browser cookie override the instance palette", async () => {
    document.cookie = "hoglake-color-theme=gruvbox; path=/";
    instance("catppuccin");
    renderApp("/");
    // Applied before /v1/info answers, and kept once it does.
    expect(document.documentElement.dataset.colorTheme).toBe("gruvbox");
    await screen.findByText("test-instance");
    expect(document.documentElement.dataset.colorTheme).toBe("gruvbox");
  });

  it("falls back to the instance palette for a cookie that names no theme", async () => {
    document.cookie = "hoglake-color-theme=default; path=/";
    instance("catppuccin");
    renderApp("/");
    await screen.findByText("test-instance");
    expect(document.documentElement.dataset.colorTheme).toBe("catppuccin");
  });

  it("picks a palette for this browser from the top bar and previews it at once", async () => {
    instance("catppuccin");
    renderApp("/");
    await waitFor(() => expect(document.documentElement.dataset.colorTheme).toBe("catppuccin"));
    const picker = screen.getByRole("combobox", { name: "Color theme" });
    expect(picker).toHaveValue("");
    expect(screen.getByRole("option", { name: "instance (catppuccin)" })).toBeInTheDocument();
    const user = userEvent.setup();
    await user.selectOptions(picker, "gruvbox");
    expect(document.documentElement.dataset.colorTheme).toBe("gruvbox");
    expect(document.cookie).toContain("hoglake-color-theme=gruvbox");
    // Back to the instance's choice: the cookie goes with it.
    await user.selectOptions(picker, "");
    expect(document.documentElement.dataset.colorTheme).toBe("catppuccin");
    expect(document.cookie).not.toContain("hoglake-color-theme=");
  });

  it("shows the cookie's palette as the picker's current value and names an unthemed instance as default", async () => {
    document.cookie = "hoglake-color-theme=nord; path=/";
    instance(undefined);
    renderApp("/");
    await screen.findByText("test-instance");
    expect(screen.getByRole("combobox", { name: "Color theme" })).toHaveValue("nord");
    expect(screen.getByRole("option", { name: "instance (default)" })).toBeInTheDocument();
    expect(document.documentElement.dataset.colorTheme).toBe("nord");
  });

  it("uses default colors if instance information fails", async () => {
    applyColorTheme("nord");
    const fetch = instance("dracula", 500);
    renderApp("/");
    await waitFor(() => expect(fetch).toHaveBeenCalledWith("/v1/info", expect.anything()));
    expect(document.documentElement.dataset.colorTheme).toBeUndefined();
    expect(screen.getByRole("button", { name: "Switch to light mode" })).toBeEnabled();
  });

  it("follows system changes until the user saves a mode", async () => {
    let light = true;
    const media = new EventTarget();
    vi.stubGlobal("matchMedia", () => Object.assign(media, { matches: light }));
    instance("nord");
    const view = renderApp("/");
    await waitFor(() => expect(document.documentElement.dataset.colorTheme).toBe("nord"));
    expect(document.documentElement.dataset.theme).toBe("light");
    light = false;
    act(() => media.dispatchEvent(new Event("change")));
    expect(document.documentElement.dataset.theme).toBe("dark");
    await userEvent.setup().click(screen.getByRole("button", { name: "Switch to light mode" }));
    act(() => media.dispatchEvent(new Event("change")));
    expect(document.documentElement.dataset.theme).toBe("light");
    expect(document.documentElement.dataset.colorTheme).toBe("nord");
    view.unmount();
    renderApp("/");
    expect(document.documentElement.dataset.theme).toBe("light");
  });
});
