// Places in the Mandelbrot set worth a render, and the job spec for one.
// `w` is the width of the view in the complex plane, `it` the iteration
// limit, `p` the palette, `c` iterations per palette cycle. Every job is
// SIZE x SIZE in TILE x TILE tiles with SAMPLES x SAMPLES samples a pixel.
import { hexOf, f64Of } from "./fractal.js";

export const SIZE = 1024;
export const TILE = 128;
export const SAMPLES = 3;
// The most iterations a tile may take if every sample ran to max_iter
// (MAX_TILE_WORK in src/fractal.rs): keeps every tile far below the 30 s
// event deadline.
export const MAX_TILE_WORK = 1_200_000_000;
export const maxIterFor = (spec) => Math.floor(MAX_TILE_WORK / (spec.tile * spec.tile * spec.samples * spec.samples));

// Colourful and busy first (no large black interiors, which read as
// missing tiles): the bots take them in order.
export const VIEWS = [
  { name: "Spiral galaxy", x: 0.432539867562512, y: 0.226118675951765, w: 3e-12, it: 8000, p: 0, c: 300 },
  { name: "Seahorse lace", x: -0.743643887037151, y: 0.13182590420533, w: 3e-11, it: 8000, p: 1, c: 300 },
  { name: "Needle flower", x: -1.7864402555, y: 0, w: 4e-10, it: 8000, p: 2, c: 200 },
  { name: "Twin spiral", x: 0.360240443437614, y: -0.641313061064803, w: 3e-11, it: 8000, p: 1, c: 300 },
  { name: "Seahorse valley", x: -0.743643887037151, y: 0.13182590420533, w: 1.2e-5, it: 6000, p: 0, c: 120 },
  { name: "Double spiral", x: -0.7746806106269039, y: -0.1374168856037867, w: 3e-11, it: 8000, p: 2, c: 300 },
];

export function specOf(view, by) {
  const spec = {
    width: SIZE, height: SIZE, tile: TILE,
    cx: hexOf(view.x), cy: hexOf(view.y), scale: hexOf(view.w / SIZE),
    max_iter: view.it, samples: SAMPLES, palette: view.p, cycle: view.c,
    title: view.name, by,
  };
  spec.max_iter = Math.min(spec.max_iter, maxIterFor(spec));
  return spec;
}

// A view zoomed in `factor` times around pixel (px, py) of `spec`, with a
// higher iteration limit, within the cap.
export function zoomInto(spec, px, py, factor, by) {
  const scale = f64Of(spec.scale);
  const x = f64Of(spec.cx) + (px - spec.width / 2) * scale;
  const y = f64Of(spec.cy) - (py - spec.height / 2) * scale;
  const it = Math.min(maxIterFor(spec), Math.round(spec.max_iter * 1.25));
  return { ...spec, cx: hexOf(x), cy: hexOf(y), scale: hexOf(scale / factor), max_iter: it,
    title: `${spec.title.replace(/ ×\d+$/, "")} ×${factor}`.slice(0, 80), by };
}
