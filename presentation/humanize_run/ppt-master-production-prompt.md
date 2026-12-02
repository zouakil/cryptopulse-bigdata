# PPT Master Production Prompt

> Humanize PPT stops at the semantic contract. PPT Master owns the native PowerPoint project and must follow its own authorities end to end. Do not reimplement PPT Master in Humanize and do not patch the exported OOXML in Humanize.

## Resolve PPT Master

Set `PPT_MASTER_SKILL_DIR` to the first existing directory below:

  1. `C:\Users\zakar\.gemini\antigravity-cli\brain\f4ff0d69-b28f-482c-b39d-51d274143670\scratch\ext_skills\ppt-master\skills\ppt-master`
  2. `~/.agents/skills/ppt-master`
  3. `~/.codex/skills/ppt-master`
  4. `~/projects/ppt-master/skills/ppt-master`

If using the cloned repository, read its `AGENTS.md` first. In every install shape, read `$PPT_MASTER_SKILL_DIR/SKILL.md` completely before creating or changing a PPT project.

Use the verified interpreter below for every PPT Master script:

```bash
PPT_MASTER_PYTHON='C:\Users\zakar\OneDrive\Desktop\CryptoPulse\.venv\Scripts\python.exe'
"$PPT_MASTER_PYTHON" -c 'import sys; assert sys.version_info >= (3, 10), sys.version'
```

Detected version: `3.13.15`.

## Resolved route

- Route: `main-svg-pipeline`
- Canvas: `ppt169`
- Humanize slides: 8
- Recommended visual style: `dark-tech`
- Native table/chart objects: `false`
- Page transition: `fade`
- Object animation: `none`
- Animation trigger: `after-previous`
- Native presenter requested: `true` (speaker notes feed PowerPoint Presenter View; no HTML renderer is added)
- Raw PPTX template: `none`

## Inputs

- Canonical Humanize source contract: `C:\Users\zakar\OneDrive\Desktop\CryptoPulse\presentation\humanize_run\ppt-master-source.md`
- Humanize AST support files: `deck_brief.md`, `ast_outline.md`, `slide_plan.json`, `speaker_intent.md`, `asset_manifest.md`, `video_slots.json`, `style_brief.md`
- Original source: `C:\Users\zakar\OneDrive\Desktop\CryptoPulse\presentation\source_fr.md`

## Initialize

```bash
"$PPT_MASTER_PYTHON" "$PPT_MASTER_SKILL_DIR/scripts/project_manager.py" init "cryptopulse_fr" --format ppt169 --dir "C:\Users\zakar\OneDrive\Desktop\CryptoPulse\presentation\humanize_run\outputs\ppt-master-projects"
# Capture the printed project path as <project_path>. These files are disposable handoff copies, so the main-pipeline --move rule is safe:
"$PPT_MASTER_PYTHON" "$PPT_MASTER_SKILL_DIR/scripts/project_manager.py" import-sources "<project_path>" \
  "C:\Users\zakar\OneDrive\Desktop\CryptoPulse\presentation\humanize_run\outputs\ppt-master-handoff\ppt-master-source.md" \
  "C:\Users\zakar\OneDrive\Desktop\CryptoPulse\presentation\humanize_run\outputs\ppt-master-handoff\original-source.md" --move
```

## Route rules

- Follow PPT Master's `SKILL.md` Steps 1–7 in strict serial order.
- Do not skip or auto-answer the mandatory three-stage Strategist confirmation. Humanize's plan is the story recommendation; the user's confirmed PPT Master values win.
- Read `ppt-master-source.md` as the content contract. Preserve its page order/count unless the user changes them at the confirmation gate.
- Generate pages sequentially in the current main agent; obey PPT Master's no-subagent/no-batch SVG rules.
- Map `speaker_intent` into `notes/total.md` one-to-one before export.

- Humanize media paths are intent/target records. PPT Master must remap them into its own `images/`, `design_spec.md §VIII`, native SVG, or an explicit reported fallback; never leave a broken external path in the PPTX.
- Do not auto-run PPT Master's optional visual-review workflow.

## Native export

- Run PPT Master's own quality/validation gates before export.
- Export with `-t fade` in addition to the workflow's required command shape.
- Keep PPT Master's project export as the source of truth, then place a byte-identical copy at `C:\Users\zakar\OneDrive\Desktop\CryptoPulse\presentation\humanize_run\outputs\ppt-master-rendered\deck.pptx`.
- Write `C:\Users\zakar\OneDrive\Desktop\CryptoPulse\presentation\humanize_run\outputs\ppt-master-rendered\render_manifest.json` with the PPT Master commit/version, project path, canonical export path, copied deck path, route, export flags, and validation results.

## Humanize presentation checkup

After the native deck exists, run:

```bash
"$PPT_MASTER_PYTHON" "C:\Users\zakar\.gemini\antigravity-cli\brain\f4ff0d69-b28f-482c-b39d-51d274143670\scratch\ext_skills\humanize-ppt\scripts\humanize_ppt.py" --qa-from "C:\Users\zakar\OneDrive\Desktop\CryptoPulse\presentation\humanize_run\outputs\ppt-master-rendered\deck.pptx" --out "C:\Users\zakar\OneDrive\Desktop\CryptoPulse\presentation\humanize_run" --renderer ppt-master --ppt-master-transition fade --max-qa-iterations 3
```

Humanize checks OOXML package integrity, page count, editable objects, placeholders, speaker notes, AST drift, relationships, transitions, and requested native objects. Apply `fix_prompt.md` in PPT Master's author source and re-export; never repair the deck by post-processing it inside Humanize.
