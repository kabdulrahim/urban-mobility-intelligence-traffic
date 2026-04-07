# Proposed solution figures (editable sources)

These files support the **mandatory** solution-section figures:

1. **System architecture** — major components, interactions, end-to-end data flow, inputs and outputs.
2. **Implementation structure** — code-level modules, key functions, and calling relationships.

## Files

| File | Purpose |
|------|---------|
| `system-architecture.svg` | End-to-end data flow: inputs, ETL (Bronze/Silver), analytics, Gold, outputs, Spark runtime notes |
| `implementation-structure.svg` | `main.py` / `run_pipeline` / `MobilityPipeline.run()` and callees; packages at bottom |

## Display size

Both diagrams use **`transform="scale(1.35)"`** with a matching **`viewBox`** so text and shapes render **~35% larger** than the original coordinates—better for **PowerPoint** at full slide width (`width="1920"` on the root `<svg>`).

## How to use (recommended)

1. Open each `.svg` in **Inkscape**, **PowerPoint** (Insert → Pictures), **draw.io** (File → Import from Device), or **Figma**.
2. **Customize** colors, fonts, line weights, and layout so the figure matches your slide template and reflects your authorship.
3. Export to **PDF or high-resolution PNG** for the final deck if required.
4. Add a **figure caption** in your slides (e.g., data flow direction, optional vs mandatory paths).

## Verification (accuracy)

Diagrams were aligned to:

- `src/pipeline.py` — `MobilityPipeline` stage order and imports
- `main.py` — `run`, `generate`, `benchmark`, `info`
- `src/materialization/gold_tables.py` — `materialize_all` and sub-call order
- `config/pipeline_config.yaml` — default paths and `local[*]` master

Re-check after any refactor.

## Academic integrity

Course rules often require figures to be **original student work** and may **prohibit AI-generated images** (e.g., DALL-E, Midjourney). These files are **hand-authored SVG markup** (vector layout + labels), not neural image generation. You are expected to **review, edit, and take ownership** of the final appearance in your submission. If your instructor requires diagrams built only in a specific tool, recreate the same structure there using this repo as the source of truth.
