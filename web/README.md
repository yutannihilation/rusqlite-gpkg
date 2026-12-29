# Web Demo

This demo creates GeoPackages in a Web Worker, writes them to OPFS, then downloads them.

- **Vector**: random points in a feature layer.
- **Raster**: the Mandelbrot set as a Web Mercator tile pyramid. The page reads
  the tiles back from the finished GeoPackage, so you can zoom in and out before
  downloading it.

## Local build

```sh
wasm-pack build web/wasm --target web --out-dir ../pkg --out-name rusqlite_gpkg_web
```

Then serve the `web/` directory over HTTP (for example with `python -m http.server`).

## GitHub Pages

The workflow `.github/workflows/pages-demo.yml` builds the wasm package and deploys the static files in `web/`.

## Web Design Notes

The demo under `web/` is intentionally technical and shows one practical way to
integrate `rusqlite-gpkg` in a browser app.

Architecture used by the demo:

- `web/main.js`: main-thread UI only (buttons/selects/status, download trigger,
  and the tile viewer).
- `web/worker.js`: runs heavy work off the UI thread and owns OPFS handles.
- `web/wasm/src/lib.rs`: generates the points through `rusqlite-gpkg`.
- `web/wasm/src/tiles.rs`: draws the tiles, stores them with
  `GpkgTilePyramid::put_image()` (the `image` feature), and reads them back
  (`TileReader`).
- `web/wasm/src/io.rs`: bridges OPFS `FileSystemSyncAccessHandle` to Rust
  `Read/Write/Seek` and `SetLen`.

Why this demo uses Hybrid VFS:

- `HybridVfsBuilder` lets you route the main SQLite file to a custom writer
  (`OpfsFile` here) while keeping sidecar files in memory. A full copy of the
  main file is kept in memory, too, so this does not reduce the memory use.
- This is useful when you want explicit control of where bytes go during
  generation, and when you want to connect custom browser storage flows.
- In this demo, `HybridVfsBuilder::new_with_set_len(writer).open_gpkg("demo.sqlite")`
  registers a default VFS on first use, then reuses that registration and
  replaces the writer on later calls.
- `OpfsFile` implements `SetLen`, so the OPFS file shrinks when SQLite shrinks the
  database. For a writer that is only `Write + Seek`, use
  `Gpkg::open_with_writer("demo.sqlite", writer)`.

Implementation hints for your own app:

1. Keep OPFS sync handles in a Worker (not main thread).
2. Keep UI and generation separated; pass only small control messages in, and
   transfer `ArrayBuffer` out.
3. Use small test sizes first, then scale up (100 -> 10k -> 1M) and monitor
   elapsed time in the UI.
4. To read a GeoPackage, `Gpkg::from_bytes()` is enough if it fits in memory; no
   OPFS handle is needed. Tiles come back as encoded images, so a `Blob` URL can
   show them in an `<img>` without decoding them in Rust.
