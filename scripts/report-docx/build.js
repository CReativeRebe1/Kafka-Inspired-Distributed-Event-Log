// Build docs/report/REPORT.docx from docs/report/REPORT.md (single source of truth).
//   cd scripts/report-docx && npm install && node build.js
// Supports exactly the Markdown the report uses: headings, paragraphs, bold/italic/code/links,
// bullet + numbered lists (nested), tables, images (with captions), block quotes, code fences.
const fs = require("fs");
const path = require("path");
const {
  AlignmentType, BorderStyle, Document, ExternalHyperlink, Footer, Header, HeadingLevel, ImageRun,
  LevelFormat, PageBreak, PageNumber, Packer, Paragraph, ShadingType, Table, TableCell, TableOfContents,
  TableRow, TextRun, WidthType,
} = require("docx");

const ROOT = path.resolve(__dirname, "..", "..");
const SRC = path.join(ROOT, "docs", "report", "REPORT.md");
const OUT = path.join(ROOT, "docs", "report", "REPORT.docx");
const MD_DIR = path.dirname(SRC);

// A4, 1-inch margins → 9026 DXA (6.27 in) of usable width.
const PAGE = { width: 11906, height: 16838, margin: 1440 };
const CONTENT_DXA = PAGE.width - 2 * PAGE.margin;
const CONTENT_IN = CONTENT_DXA / 1440;
const FONT = "Calibri";
const MONO = "Consolas";
const ACCENT = "1F3864";

// ---------------------------------------------------------------------------- inline markdown
function inlineRuns(text, base = {}) {
  const runs = [];
  const re = /(\*\*[^*]+\*\*|`[^`]+`|\[[^\]]+\]\([^)]+\)|\*[^*\s][^*]*\*)/g;
  let last = 0;
  let m;
  const plain = (t) => t && runs.push(new TextRun({ text: t, font: FONT, ...base }));
  while ((m = re.exec(text)) !== null) {
    plain(text.slice(last, m.index));
    const tok = m[0];
    if (tok.startsWith("**")) {
      runs.push(...inlineRuns(tok.slice(2, -2), { ...base, bold: true }));
    } else if (tok.startsWith("`")) {
      runs.push(new TextRun({ text: tok.slice(1, -1), font: MONO, size: 19, ...base,
        shading: { type: ShadingType.CLEAR, fill: "F2F2F2", color: "auto" } }));
    } else if (tok.startsWith("[")) {
      const lm = /^\[([^\]]+)\]\(([^)]+)\)$/.exec(tok);
      const label = lm[1].replace(/`/g, "");
      if (/^https?:/.test(lm[2])) {
        runs.push(new ExternalHyperlink({ link: lm[2], children: [
          new TextRun({ text: label, font: FONT, style: "Hyperlink", ...base })] }));
      } else {
        // repository-relative link: the docx is standalone, so name the file instead
        runs.push(new TextRun({ text: label, font: FONT, italics: true, ...base }));
      }
    } else {
      runs.push(...inlineRuns(tok.slice(1, -1), { ...base, italics: true }));
    }
    last = m.index + tok.length;
  }
  plain(text.slice(last));
  return runs;
}

// ---------------------------------------------------------------------------- images
function pngSize(file) {
  const b = fs.readFileSync(file);
  return { w: b.readUInt32BE(16), h: b.readUInt32BE(20), data: b };
}

let figureNo = 0;
function imageBlock(alt, rel) {
  const file = path.resolve(MD_DIR, rel);
  const { w, h, data } = pngSize(file);
  const maxW = CONTENT_IN * 96;            // px at 96 dpi
  const maxH = 7.6 * 96;
  // Fit inside the text block (never upscale); very tall diagrams are limited by height.
  const scale = Math.min(maxW / w, maxH / h, 1);
  const width = Math.round(w * scale);
  const height = Math.round(h * scale);
  figureNo += 1;
  return [
    new Paragraph({ alignment: AlignmentType.CENTER, spacing: { before: 120, after: 60 }, keepNext: true,
      children: [new ImageRun({ type: "png", data, transformation: { width, height },
        altText: { title: alt, description: alt, name: path.basename(file) } })] }),
    new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 200 },
      children: [new TextRun({ text: `Figure ${figureNo}: ${alt}`, italics: true, size: 18, color: "595959", font: FONT })] }),
  ];
}

// ---------------------------------------------------------------------------- tables
function tableBlock(lines) {
  const rows = lines
    .filter((l, i) => !(i === 1 && /^\|?\s*:?-{2,}/.test(l)))
    .map((l) => l.trim().replace(/^\|/, "").replace(/\|$/, "").split("|").map((c) => c.trim()));
  const cols = rows[0].length;
  // column widths proportional to content length (with a floor), summing to the content width
  const len = Array.from({ length: cols }, (_, c) =>
    Math.max(...rows.map((r) => (r[c] || "").replace(/[*`]/g, "").length), 4));
  const weights = len.map((x) => Math.min(Math.max(x, 6), 60));
  const total = weights.reduce((a, b) => a + b, 0);
  const widths = weights.map((x) => Math.floor((x / total) * CONTENT_DXA));
  widths[cols - 1] += CONTENT_DXA - widths.reduce((a, b) => a + b, 0);
  const border = { style: BorderStyle.SINGLE, size: 4, color: "BFBFBF" };
  const borders = { top: border, bottom: border, left: border, right: border };
  return new Table({
    width: { size: CONTENT_DXA, type: WidthType.DXA },
    columnWidths: widths,
    rows: rows.map((r, ri) => new TableRow({
      tableHeader: ri === 0,
      cantSplit: true,
      children: widths.map((wd, ci) => new TableCell({
        width: { size: wd, type: WidthType.DXA },
        borders,
        margins: { top: 60, bottom: 60, left: 100, right: 100 },
        shading: ri === 0 ? { type: ShadingType.CLEAR, fill: "DCE3F0", color: "auto" } : undefined,
        children: [new Paragraph({ spacing: { before: 0, after: 0 },
          children: inlineRuns(r[ci] || "", { size: 19, ...(ri === 0 ? { bold: true } : {}) }) })],
      })),
    })),
  });
}

// ---------------------------------------------------------------------------- block parser
function parse(md) {
  const lines = md.replace(/\r/g, "").split("\n");
  const out = [];
  let numberedInstance = 0;
  let inNumbered = false;
  let i = 0;
  const title = { title: "", subtitle: [] };

  // Title block: "# title" then lines until the first "---"
  if (lines[0].startsWith("# ")) {
    title.title = lines[0].slice(2).trim();
    i = 1;
    while (i < lines.length && lines[i].trim() !== "---") {
      if (lines[i].trim()) title.subtitle.push(lines[i].trim());
      i++;
    }
  }

  while (i < lines.length) {
    const line = lines[i];
    const t = line.trim();
    if (!t) { i++; continue; }
    if (t === "---") { i++; continue; }

    // headings
    const h = /^(#{2,4})\s+(.*)$/.exec(t);
    if (h) {
      inNumbered = false;
      const level = h[1].length;
      const text = h[2];
      const breakBefore = level === 2 && out.length > 0 && /^(\d+\.|References|Appendix A)/.test(text);
      out.push(new Paragraph({
        heading: level === 2 ? HeadingLevel.HEADING_1 : level === 3 ? HeadingLevel.HEADING_2 : HeadingLevel.HEADING_3,
        pageBreakBefore: breakBefore,
        children: inlineRuns(text.replace(/\*/g, "")),
      }));
      i++; continue;
    }

    // code fence
    if (t.startsWith("```")) {
      i++;
      const code = [];
      while (i < lines.length && !lines[i].trim().startsWith("```")) code.push(lines[i++]);
      i++;
      code.forEach((c, k) => out.push(new Paragraph({
        spacing: { before: k === 0 ? 120 : 0, after: k === code.length - 1 ? 160 : 0 },
        shading: { type: ShadingType.CLEAR, fill: "F2F2F2", color: "auto" },
        children: [new TextRun({ text: c || " ", font: MONO, size: 17 })] })));
      continue;
    }

    // image
    const im = /^!\[([^\]]*)\]\(([^)]+)\)$/.exec(t);
    if (im) { out.push(...imageBlock(im[1], im[2])); i++; continue; }

    // table
    if (t.startsWith("|")) {
      const tl = [];
      while (i < lines.length && lines[i].trim().startsWith("|")) tl.push(lines[i++]);
      out.push(tableBlock(tl));
      out.push(new Paragraph({ spacing: { after: 120 }, children: [] }));
      continue;
    }

    // block quote
    if (t.startsWith(">")) {
      out.push(new Paragraph({
        indent: { left: 567 }, spacing: { before: 120, after: 120 },
        border: { left: { style: BorderStyle.SINGLE, size: 12, color: ACCENT, space: 8 } },
        children: inlineRuns(t.replace(/^>\s?/, "")),
      }));
      i++; continue;
    }

    // lists (bullets: "-" or "*"; numbered: "1."), nesting by leading spaces
    const li = /^(\s*)([-*]|\d+\.)\s+(.*)$/.exec(line);
    if (li) {
      const indent = li[1].length;
      const level = Math.min(Math.floor(indent / 2), 2);
      const numbered = /\d+\./.test(li[2]);
      if (numbered && level === 0 && !inNumbered) { numberedInstance += 1; inNumbered = true; }
      out.push(new Paragraph({
        numbering: numbered ? { reference: "numbers", level, instance: numberedInstance }
                            : { reference: "bullets", level },
        spacing: { before: 0, after: 60 },
        children: inlineRuns(li[3]),
      }));
      i++; continue;
    }
    inNumbered = false;

    // paragraph: join consecutive non-blank, non-structural lines
    const para = [t];
    i++;
    while (i < lines.length) {
      const n = lines[i].trim();
      if (!n || /^(#{2,4}\s|```|\||>|!\[|---$)/.test(n) || /^(\s*)([-*]|\d+\.)\s+/.test(lines[i])) break;
      para.push(n);
      i++;
    }
    out.push(new Paragraph({ spacing: { after: 140 }, children: inlineRuns(para.join(" ")) }));
  }
  return { title, body: out };
}

// ---------------------------------------------------------------------------- document
function build() {
  const md = fs.readFileSync(SRC, "utf8");
  const { title, body } = parse(md);
  const subtitle = title.subtitle.map((s) => s.replace(/\*\*/g, ""));

  const cover = [
    new Paragraph({ spacing: { before: 2600, after: 240 }, alignment: AlignmentType.CENTER,
      children: [new TextRun({ text: "Kafka-Inspired Distributed Event Log", font: FONT, size: 52, bold: true, color: ACCENT })] }),
    new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 600 },
      children: [new TextRun({ text: "Final Report", font: FONT, size: 32, color: "404040" })] }),
    ...subtitle.map((s) => new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 160 },
      children: [new TextRun({ text: s, font: FONT, size: 24 })] })),
    new Paragraph({ alignment: AlignmentType.CENTER, spacing: { before: 600 },
      children: [new TextRun({ text: "Source code, design documents and demonstrations accompany this report in the project repository.",
        font: FONT, size: 20, italics: true, color: "595959" })] }),
    new Paragraph({ children: [new PageBreak()] }),
    new Paragraph({ spacing: { after: 200 }, children: [new TextRun({ text: "Contents", font: FONT, size: 32, bold: true, color: ACCENT })] }),
    new TableOfContents("Contents", { hyperlink: true, headingStyleRange: "1-2" }),
    new Paragraph({ children: [new PageBreak()] }),
  ];

  const bulletLevels = [0, 1, 2].map((l) => ({
    level: l, format: LevelFormat.BULLET, text: ["•", "–", "◦"][l], alignment: AlignmentType.LEFT,
    style: { paragraph: { indent: { left: 567 * (l + 1), hanging: 283 } } } }));
  const numberLevels = [0, 1, 2].map((l) => ({
    level: l, format: [LevelFormat.DECIMAL, LevelFormat.LOWER_LETTER, LevelFormat.LOWER_ROMAN][l],
    text: `%${l + 1}.`, alignment: AlignmentType.LEFT,
    style: { paragraph: { indent: { left: 567 * (l + 1), hanging: 340 } } } }));

  const doc = new Document({
    creator: "Team 6",
    title: title.title,
    description: "Distributed Systems major project, Topic 28",
    // Word fills in the table of contents on open (it asks once whether to update fields).
    features: { updateFields: true },
    styles: {
      default: { document: { run: { font: FONT, size: 22 }, paragraph: { spacing: { line: 276 } } } },
      paragraphStyles: [
        { id: "Heading1", name: "Heading 1", basedOn: "Normal", next: "Normal", quickFormat: true,
          run: { font: FONT, size: 32, bold: true, color: ACCENT },
          paragraph: { spacing: { before: 360, after: 160 }, keepNext: true, keepLines: true, outlineLevel: 0 } },
        { id: "Heading2", name: "Heading 2", basedOn: "Normal", next: "Normal", quickFormat: true,
          run: { font: FONT, size: 26, bold: true, color: ACCENT },
          paragraph: { spacing: { before: 280, after: 120 }, keepNext: true, keepLines: true, outlineLevel: 1 } },
        { id: "Heading3", name: "Heading 3", basedOn: "Normal", next: "Normal", quickFormat: true,
          run: { font: FONT, size: 23, bold: true, color: "404040" },
          paragraph: { spacing: { before: 200, after: 80 }, keepNext: true, keepLines: true, outlineLevel: 2 } },
      ],
    },
    numbering: { config: [
      { reference: "bullets", levels: bulletLevels },
      { reference: "numbers", levels: numberLevels },
    ] },
    sections: [{
      properties: { page: { size: { width: PAGE.width, height: PAGE.height },
        margin: { top: PAGE.margin, bottom: PAGE.margin, left: PAGE.margin, right: PAGE.margin } },
        titlePage: true },
      headers: { default: new Header({ children: [new Paragraph({ alignment: AlignmentType.RIGHT,
        children: [new TextRun({ text: "Kafka-Inspired Distributed Event Log · Team 6", size: 16, color: "808080", font: FONT })] })] }) },
      footers: { default: new Footer({ children: [new Paragraph({ alignment: AlignmentType.CENTER,
        children: [new TextRun({ children: ["Page ", PageNumber.CURRENT, " of ", PageNumber.TOTAL_PAGES], size: 16, color: "808080", font: FONT })] })] }) },
      children: [...cover, ...body],
    }],
  });

  return Packer.toBuffer(doc).then((buf) => {
    fs.writeFileSync(OUT, buf);
    console.log(`wrote ${OUT} (${figureNo} figures, ${(buf.length / 1024).toFixed(0)} KB)`);
  });
}

build().catch((e) => { console.error(e); process.exit(1); });
