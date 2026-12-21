# November in Seattle

[![A sales dashboard showing the November filter](walkthrough-cover.jpg)](retail-walkthrough.mp4)

[Video](retail-walkthrough.mp4) · [Transcript](transcript.md) · [Subtitles](retail-walkthrough.srt) · [WebVTT](retail-walkthrough.vtt) · [Example export](retail-2025-11.csv)

**How much did one store earn from pickup orders in November?** Follow a sale from the dashboard back to the checks behind it. The three-minute video uses the [v0.1.0 release](https://github.com/shivam1-dotcom/walmart-data-engineering/releases/tag/v0.1.0), English narration and on-screen captions.

Download this branch as a ZIP or clone it. Extract the files together and open **[index.html](index.html)** locally for chapter navigation, a transcript and an offline dashboard. GitHub displays HTML files as source. For a standalone copy of the video, use the download button on the MP4 file.

## Try the example

1. Open [retail-sales.html](retail-sales.html) in your browser. The default view shows $829,283.04 in synthetic net sales.
2. Select November, the West region, Seattle store 10 and Pickup. The filter should return 46 completed orders.
3. Export the selection. Compare it with the [one-row CSV](retail-2025-11.csv). Net sales were $1,916.28, merchandise cost was $1,409.31 and gross profit was $506.97.
4. Reset the filters and compare the Profitability and Pipeline tabs. Pipeline shows saved results from a local build.

## Recording and checks

This 1440 × 810 H.264 copy runs for 3 minutes 9 seconds and includes AAC audio. An offline Chrome session supplied the dashboard footage. The recording adds a pointer, focus marks, explanatory titles and English speech synthesized with [Kokoro](https://huggingface.co/hexgrad/Kokoro-82M). No voice model ships in the repository.

[SHA256SUMS](SHA256SUMS) covers the player, released report, MP4, poster, transcript, export and both subtitle files. The report is a frozen copy of the published v0.1.0 HTML. It contains synthetic aggregates only. Rebuild the current sample with `python -m retail sample` from the repository root.

This project is independent of Walmart. The recording makes no claim about a live AWS or Databricks environment.
