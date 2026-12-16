# Presentation guides

| | Markdown (read on GitHub) | PDF |
|---|---|---|
| Türkçe | [SUNUM_REHBERI.md](SUNUM_REHBERI.md) | [SUNUM_REHBERI.pdf](SUNUM_REHBERI.pdf) |
| English | [PRESENTATION_GUIDE.md](PRESENTATION_GUIDE.md) | [PRESENTATION_GUIDE.pdf](PRESENTATION_GUIDE.pdf) |

Both guides cover the problem, the data and its Parquet layout, every method (Spark basics, Parquet, implicit ALS,
broadcast and bounded scoring, LSH, the RP3β graph walk, rank fusion, the statistics), every step with its numbers, a
real reader explained by the graph model, the final results, the challenges, the findings, the limitations, likely
questions with answers, and a suggested flow for the 12-minute talk.

- `figures/`: all figures, in English so they can go into the slides. Built from the measurements by
  `report/presentation_figures.py` (charts and diagrams) and `report/explain_figures.py` (the example reader).
- To rebuild the PDFs after editing the Markdown (Windows, Git Bash): `bash report/build_pdfs.sh`.
- `archive/`: dated working notes from the graph pilot (14–15 December), kept for provenance.
