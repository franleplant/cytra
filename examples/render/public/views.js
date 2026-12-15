// Places in the Mandelbrot set worth a render, and the job spec for one.
// `w` is the width of the view in the complex plane, `it` the iteration
// limit, `p` the palette, `c` iterations per palette cycle, `s` samples per
// pixel along each axis.
import { hexOf, f64Of } from "./fractal.js";

export const SIZE = 1024;
export const TILE = 128;

export const VIEWS = [
  { name: "Seahorse minibrot", x: -0.743643887037151, y: 0.13182590420533, w: 5e-6, it: 6000, p: 1, c: 120, s: 4 },
  { name: "Needle minibrot", x: -1.7864402555, y: 0, w: 6e-9, it: 6000, p: 2, c: 100, s: 4 },
  { name: "Seahorse valley", x: -0.743643887037151, y: 0.13182590420533, w: 1.2e-5, it: 6000, p: 0, c: 120, s: 4 },
  { name: "Double spiral", x: -0.7746806106269039, y: -0.1374168856037867, w: 1.5e-9, it: 8000, p: 2, c: 200, s: 4 },
  { name: "Twin spiral", x: 0.360240443437614, y: -0.641313061064803, w: 2e-9, it: 8000, p: 1, c: 200, s: 4 },
  { name: "Seahorse tail", x: -0.77568377, y: 0.13646737, w: 2e-6, it: 8000, p: 2, c: 90, s: 4 },
];

export function specOf(view, by) {
  return {
    width: SIZE, height: SIZE, tile: TILE,
    cx: hexOf(view.x), cy: hexOf(view.y), scale: hexOf(view.w / SIZE),
    max_iter: view.it, samples: view.s, palette: view.p, cycle: view.c,
    title: view.name, by,
  };
}

// A view zoomed in `factor` times around pixel (px, py) of `spec`.
export function zoomInto(spec, px, py, factor, by) {
  const scale = f64Of(spec.scale);
  const x = f64Of(spec.cx) + (px - spec.width / 2) * scale;
  const y = f64Of(spec.cy) - (py - spec.height / 2) * scale;
  const it = Math.min(100000, Math.round(spec.max_iter * 1.25));
  return { ...spec, cx: hexOf(x), cy: hexOf(y), scale: hexOf(scale / factor), max_iter: it,
    title: `${spec.title.replace(/ ×\d+$/, "")} ×${factor}`.slice(0, 80), by };
}
