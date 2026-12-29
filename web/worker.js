// Worker-side data generation pipeline.
//
// Why a worker:
// - OPFS sync access handles are intended to be used in workers.
// - GeoPackage generation can be expensive and would otherwise block UI.
import init, {
  generate_gpkg_to_opfs,
  generate_tiles_to_opfs,
  TileReader,
} from './pkg/rusqlite_gpkg_web.js';

let ready = false;

// Reads tiles from the last GeoPackage that the raster demo generated.
let tileReader = null;

async function initialize() {
  // wasm-bindgen init loads/instantiates the .wasm module.
  await init();
  ready = true;
  // Tell main thread that the generate buttons can be enabled.
  postMessage({ type: 'ready' });
}

initialize().catch((error) => {
  postMessage({ type: 'error', message: String(error) });
});

// Run `generate` with a sync access handle of an OPFS file, and return its
// result together with the bytes of the file.
async function generateInOpfs(filename, generate) {
  // OPFS root for this origin.
  const opfsRoot = await navigator.storage.getDirectory();
  const fileHandle = await opfsRoot.getFileHandle(filename, { create: true });
  // Design note:
  // We intentionally create a fresh sync handle per generation run.
  // Reusing one handle can be brittle because handle lifecycle/closure can happen
  // across JS/Rust boundaries. The VFS registration is reused, but file handles are not.
  const accessHandle = await fileHandle.createSyncAccessHandle();

  let count;
  try {
    // Rust creates the GeoPackage and writes through HybridVfs -> OpfsFile.
    count = generate(accessHandle);
  } finally {
    try {
      // The Rust side closes the handle when it drops the GeoPackage. This is for
      // an error before the GeoPackage takes the handle.
      accessHandle.close();
    } catch (_) {
      // The handle may already be closed by Rust code.
    }
  }

  // Read final bytes from the OPFS file handle for download.
  const outputFile = await fileHandle.getFile();
  return { count, bytes: await outputFile.arrayBuffer() };
}

async function generatePoints({ pointCount }) {
  const filename = `example_${pointCount}.gpkg`;
  const { count, bytes } = await generateInOpfs(filename, (handle) =>
    generate_gpkg_to_opfs(handle, pointCount),
  );
  // Transfer buffer ownership to avoid a structured clone copy.
  postMessage({ type: 'points-done', filename, count, bytes }, [bytes]);
}

async function generateTiles({ maxZoom }) {
  const filename = `mandelbrot_z${maxZoom}.gpkg`;
  const { count, bytes } = await generateInOpfs(filename, (handle) =>
    generate_tiles_to_opfs(handle, maxZoom),
  );

  // Open the finished file from its bytes, as an app would open a file that
  // the user picked. Free the previous one first: it is held in wasm memory.
  tileReader?.free();
  tileReader = null;
  tileReader = new TileReader(new Uint8Array(bytes));

  postMessage({ type: 'tiles-done', filename, count, maxZoom, bytes }, [bytes]);
}

// Read the four tiles that cover the same area as `parent`, one zoom level down.
function readTiles({ parent }) {
  const zoom = parent.zoom + 1;
  const tiles = [];
  for (const row of [parent.row * 2, parent.row * 2 + 1]) {
    for (const column of [parent.column * 2, parent.column * 2 + 1]) {
      tiles.push({ zoom, column, row, bytes: tileReader.tile(zoom, column, row) });
    }
  }
  postMessage({ type: 'tiles', parent, tiles });
}

const handlers = {
  'generate-points': generatePoints,
  'generate-tiles': generateTiles,
  'read-tiles': readTiles,
};

self.onmessage = async (event) => {
  if (!ready) {
    postMessage({ type: 'error', message: 'Worker is not ready yet.' });
    return;
  }

  try {
    await handlers[event.data.type](event.data);
  } catch (error) {
    postMessage({ type: 'error', message: String(error) });
  }
};
