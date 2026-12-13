import fs from "node:fs";
import path from "node:path";

const DIR = path.join(process.cwd(), "public", "data");

/** Lit un export JSON produit par jobs/export_dashboard.py ; renvoie `fallback` s'il n'existe pas encore. */
export function load(name, fallback = []) {
  try {
    return JSON.parse(fs.readFileSync(path.join(DIR, `${name}.json`), "utf-8"));
  } catch {
    return fallback;
  }
}

export const fmt = (n, d = 0) =>
  n === null || n === undefined || Number.isNaN(Number(n))
    ? "–"
    : Number(n).toLocaleString("fr-FR", { minimumFractionDigits: d, maximumFractionDigits: d });

export const hhmm = (iso) => (iso ? String(iso).slice(11, 16) : "");
