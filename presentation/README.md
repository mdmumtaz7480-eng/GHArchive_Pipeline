# Presentation

**`GHArchive_Presentation.pptx`** is the ready-to-present PowerPoint export (16 slides with speaker notes,
"Basic fonts" option: Arial and Courier New, so it looks the same on any computer). The rest of this
folder is the source it was built from.

> **Known issue:** in `GHArchive_Presentation.pptx` the table on slide 5 ("Each tool earns its place") is slightly
> too tall in PowerPoint: the last row wraps and touches the footer. The slide is already fixed in `slides/tools.html`
> and in the Slides deck; re-export the PowerPoint from the deck (Share, Export, PowerPoint, Basic fonts) to get the fix.

## Source files

Source of the 16-slide final presentation, kept here so both team members can see and version it.
The deck itself was built as a Claude "Slides" artifact (16:9, 1920x1080); speaker notes are inside
each slide file in the `<aside>` tag.

| File | Purpose |
|---|---|
| `deck.json` | Slide order, sections, fonts and title |
| `deck.css` | Shared styles (colours, type scale, cards, stats, tables) |
| `slides/*.html` | One file per slide, in the order listed in `deck.json` |
| `images/architecture_slide.png` | Cropped architecture diagram used on the architecture slide |

Images referenced as `/_blob/<id>` in the slide files are uploaded copies of files in this repository:

| Slide | `/_blob/` id | File in this repo |
|---|---|---|
| architecture | `54eee255560172e74b09434edcefa062` | `presentation/images/architecture_slide.png` |
| warehouse | `9cef8d2cdec35fe8c355a08ccded0706` | `report/warehouse_model.png` |
| dashboard | `3f05276f386dfacb08ab1524612f0938` | `dashboard/screenshots/dashboard_full_range.jpg` |

To present: open the deck in the Slides artifact and download it as PowerPoint or PDF from the
Share/Export menu (the artifact is private until its owner shares it). The speaker notes and the
Q&A sheet (`report/Presentation_QA_prep.md`) give the talk track and prepared answers.
