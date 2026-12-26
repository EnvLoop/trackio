import { afterEach, expect, it, vi } from "vitest";
import { mount, unmount } from "svelte";

const embedMock = vi.fn();

vi.mock("vega-embed", () => ({
  default: (...args) => embedMock(...args),
}));

import LinePlot from "./LinePlot.svelte";

let instance;
let target;

afterEach(async () => {
  if (instance) await unmount(instance);
  instance = undefined;
  target?.remove();
  embedMock.mockReset();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

function setupObservers() {
  vi.spyOn(HTMLCanvasElement.prototype, "getContext").mockReturnValue(null);
  vi.stubGlobal(
    "IntersectionObserver",
    class {
      constructor(cb) {
        this.cb = cb;
      }
      observe() {
        this.cb([{ isIntersecting: true }]);
      }
      disconnect() {}
    },
  );
  vi.stubGlobal(
    "ResizeObserver",
    class {
      observe() {}
      disconnect() {}
    },
  );
  vi.stubGlobal("requestAnimationFrame", () => 0);
  embedMock.mockResolvedValue({
    view: {
      width: vi.fn(),
      height: vi.fn(),
      resize: vi.fn().mockReturnThis(),
      run: vi.fn(),
      finalize: vi.fn(),
      addSignalListener: vi.fn(),
    },
  });
}

it("uses thin strokeWidth 1.25 for main line marks", async () => {
  setupObservers();
  target = document.createElement("div");
  document.body.append(target);
  instance = mount(LinePlot, {
    target,
    props: {
      data: [
        { step: 1, "train/loss": 0.5, run: "r1" },
        { step: 2, "train/loss": 0.3, run: "r1" },
      ],
      x: "step",
      y: "train/loss",
      colorMap: { r1: "#3B82F6" },
    },
  });
  await vi.waitFor(() => expect(embedMock).toHaveBeenCalledTimes(1));
  const spec = embedMock.mock.calls[0][1];
  const plotLayer = spec.layer.find((layer) => layer.name === "plot");
  expect(plotLayer.mark.type).toBe("line");
  expect(plotLayer.mark.strokeWidth).toBe(1.25);
});

it("uses thin strokeWidth 1.25 for smoothed line and 0.75 opacity 0.25 for raw background layer", async () => {
  setupObservers();
  target = document.createElement("div");
  document.body.append(target);
  instance = mount(LinePlot, {
    target,
    props: {
      data: [
        { step: 1, "train/loss": 0.5, run: "r1", data_type: "original" },
        { step: 2, "train/loss": 0.3, run: "r1", data_type: "original" },
        { step: 1, "train/loss": 0.48, run: "r1", data_type: "smoothed" },
        { step: 2, "train/loss": 0.32, run: "r1", data_type: "smoothed" },
      ],
      x: "step",
      y: "train/loss",
      colorMap: { r1: "#3B82F6" },
    },
  });
  await vi.waitFor(() => expect(embedMock).toHaveBeenCalledTimes(1));
  const spec = embedMock.mock.calls[0][1];
  const originalLayer = spec.layer.find((layer) => layer.name === "original");
  const plotLayer = spec.layer.find((layer) => layer.name === "plot");
  expect(originalLayer.mark.strokeWidth).toBe(0.75);
  expect(originalLayer.mark.opacity).toBe(0.25);
  expect(plotLayer.mark.strokeWidth).toBe(1.25);
});
