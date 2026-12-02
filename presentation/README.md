# Presentation

**`GHArchive_Presentation.pptx`** is the ready-to-present PowerPoint export (12 slides with speaker notes,
"Basic fonts" option: Arial and Courier New, so it looks the same on any computer; redesigned with larger text, editable diagrams, icons and a progress bar). The rest of this
folder is the source it was built from. The file was checked by rendering it in Microsoft PowerPoint:
all 12 slides fit with no text overflow.

## Source files

Source of the 12-slide final presentation, kept here so both team members can see and version it.
The deck itself was built as a Claude "Slides" artifact (16:9, 1920x1080); speaker notes are inside
each slide file in the `<aside>` tag.

| File | Purpose |
|---|---|
| `deck.json` | Slide order, sections, fonts and title |
| `deck.css` | Shared styles (colours, type scale, cards, stats, tables) |
| `slides/*.html` | One file per slide, in the order listed in `deck.json` |

The architecture and warehouse diagrams are built from editable shapes inside the slides (no pictures). The only
pictures are two sharp crops of the dashboard tiles, in `images/`: `dashboard_tiles_1_2.jpg` (slide 8) and
`dashboard_tiles_3_4.jpg` (slide 9), referenced in the slide files as `/_blob/809c3aec94399cae8438eed8c03e304e` and
`/_blob/d6bb6a6839cb5748c9e21362778bc5ec`.

To present: open the deck in the Slides artifact and download it as PowerPoint or PDF from the
Share/Export menu (the artifact is private until its owner shares it). The speaker notes and the
Q&A sheet (`report/Presentation_QA_prep.md`) give the talk track and prepared answers.
