# Fuzzing

Fuzz tests with [cargo-fuzz](https://github.com/rust-fuzz/cargo-fuzz). This is
a separate package, not part of the crate, because it needs a nightly compiler.

- `read_gpkg`: reads a GeoPackage in which some bytes are overwritten. It must
  not panic or hang.
- `geometry_blob`: changes a layer with SQL, using any bytes as geometries.
  The spatial index that the triggers maintain must be the same as the one that
  `rebuild_spatial_index()` makes, and a geometry that was written must be the
  same after it is read and written again.

## Run

```sh
rustup toolchain install nightly
cargo install cargo-fuzz

# In the root of the repository. The first build takes a few minutes.
cargo +nightly fuzz run read_gpkg -- -len_control=0 -max_len=512 -timeout=10 -max_total_time=300
cargo +nightly fuzz run geometry_blob -- -len_control=0 -max_len=512 -timeout=10 -max_total_time=300
```

Without `-max_total_time`, it runs until it finds a failure. `-len_control=0`
matters: by default, libFuzzer starts with inputs of a few bytes, which are too
short for a coordinate, and at some 100 runs per second it takes long to get to
longer ones.

A failing input is saved in `fuzz/artifacts/<target>/`. To run it again:

```sh
cargo +nightly fuzz run <target> fuzz/artifacts/<target>/<file>
```

When you fix a bug found this way, add a regression test for it to the crate.
