/*
 * The Dutch side of the product descriptions.
 *
 * Dutch is a Shopify translation on top of the English text, so a product
 * made after December 2026 would show its English description on /nl. This
 * writes the missing ones, in the style of the 774 that were written and
 * checked by hand, and rewrites one when its English source has changed.
 * A Dutch text that still belongs to its English source is never touched.
 *
 * Product titles and the delivery option stay English on purpose: the theme
 * compares on those words.
 */

import Anthropic from "@anthropic-ai/sdk";

const MODEL = process.env.DESCRIPTION_MODEL || "claude-opus-5-5";
const MAX_PER_RUN = Number(process.env.DESCRIPTION_MAX_PER_RUN || 30);

// Opus 5.5 list prices per million tokens, for the run report only.
const PRICE_IN = 4;
const PRICE_OUT = 20;

const esc = (s) => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");

const MONTHS = {
  January: "januari",
  February: "februari",
  March: "maart",
  April: "april",
  May: "mei",
  June: "juni",
  July: "juli",
  August: "augustus",
  September: "september",
  October: "oktober",
  November: "november",
  December: "december"
};

const LABELS = {
  "Style code": "Artikelnummer",
  Colorway: "Kleur",
  Release: "Release",
  Upper: "Materiaal",
  Material: "Materiaal",
  Season: "Seizoen",
  Includes: "Bevat"
};

/* The rows under an English description, as [{ label, value }] in HTML text. */
export function readDetails(html) {
  return [...String(html).matchAll(/<li>\s*<strong>\s*(.*?)\s*:?\s*<\/strong>\s*:?\s*([\s\S]*?)\s*<\/li>/g)].map((m) => ({
    label: m[1].replace(/:$/, ""),
    value: m[2]
  }));
}

// Codes and colour names stay as they are; only words a Dutch reader expects in Dutch change.
export function dutchDetail({ label, value }, material) {
  let out = value;

  if (label === "Release") out = value.replace(/^[A-Z][a-z]+/, (m) => MONTHS[m] || m);
  if (label === "Season") out = value.replace("Spring/Summer", "lente/zomer").replace("Fall/Winter", "herfst/winter");
  if (label === "Includes") out = value.replace(" and sweatpants", " en joggingbroek");
  if ((label === "Upper" || label === "Material") && material) out = esc(material);

  return { label: LABELS[label] || label, value: out };
}

export function renderDutch(text, englishHtml) {
  const details = readDetails(englishHtml).map((d) => dutchDetail(d, text.material?.trim()));
  const hasFit = /<strong>\s*Fit:?\s*<\/strong>/.test(englishHtml);

  return (
    text.body.map((p) => `<p>${esc(p)}</p>`).join("") +
    (hasFit && text.fit ? `<p><strong>Pasvorm:</strong> ${esc(text.fit)}</p>` : "") +
    (details.length ? `<ul>${details.map((d) => `<li><strong>${d.label}:</strong> ${d.value}</li>`).join("")}</ul>` : "")
  );
}

const BANNED =
  /—|–|;|!|silhouet|tijdloos|kleurstelling|garderobe|moeiteloos|must-have|ultiem|statement|perfect voor|StockX|\bGOAT\b|gelimiteerd|limited|laat de schoen|doet het werk|€|bijna op/i;

export function dutchProblems(text, englishHtml) {
  const out = [];
  const body = text.body.join(" ");
  const words = body.split(/\s+/).filter(Boolean).length;
  const source = String(englishHtml).replace(/<[^>]+>/g, " ");

  if (text.body.length !== 2) out.push(`${text.body.length} paragraphs instead of 2`);
  if (words < 30 || words > 85) out.push(`${words} words, needs 40-70`);

  const banned = body.match(BANNED);
  if (banned) out.push(`uses "${banned[0]}"`);

  const known = new Set(source.match(/\d+/g) || []);
  const invented = [...new Set(body.match(/\d+/g) || [])].filter((n) => !known.has(n));
  if (invented.length) out.push(`numbers that are not in the English text: ${invented.join(", ")}`);

  const english = body.match(/\b(the|with|and|shoe|which|wear it)\b/);
  if (english) out.push(`English word "${english[0]}" in the Dutch text`);

  if (/<strong>\s*Fit:?\s*<\/strong>/.test(englishHtml) && !text.fit?.trim()) out.push("the Fit line is missing");

  return out;
}

const SYSTEM = `Je schrijft de Nederlandse productteksten van {store}, een sneaker- en streetwearwinkel. Je krijgt de Engelse tekst van een product.

Schrijf zoals een goede Nederlandse sneakerwinkel: kort, gewoon, informeel (je/jij). Vertaal niet letterlijk, maar vertel de inhoud opnieuw in natuurlijk Nederlands.

- body: precies 2 alinea's, samen 40 tot 70 woorden. Alinea 1: 1 of 2 zinnen over het model of het verhaal. Alinea 2: 1 tot 3 zinnen over deze kleur en een korte, normale draagtip.
- fit: de regel over de pasvorm in het Nederlands, of een lege tekst als die er in het Engels niet is. Gebruik deze zinnen: "Valt normaal. Kies je eigen maat." / "Valt groot. De meeste mensen gaan een hele maat omlaag." / "Valt klein. De meeste mensen gaan een halve maat omhoog." / "Valt normaal, wel iets smal. Brede voeten? Ga een halve maat omhoog." / "Valt oversized. Kies je eigen maat, of een maat kleiner als je hem minder wijd wilt." Zet er bij dames, GS, PS en kinderen "Damesmaten. ", "GS-maten. ", "PS-maten. " of "Kindermaten. " voor. Neem altijd het advies uit de Engelse tekst over.
- material: de waarde achter Upper of Material in het Nederlands (bijvoorbeeld "Leer en mesh", "Suède", "Mesh met synthetische overlays", "Fleece van katoenmix"), of een lege tekst als die er niet is.

Regels:
- Alleen feiten uit de Engelse tekst. Niets toevoegen; jaartallen en namen exact overnemen. Minder belangrijke details mag je weglaten.
- Engels blijven: modelnamen, kleurnamen (Light Pumice, Sail), techniek (Air-unit, Swoosh, waffle-zool, colorway, mudguard, ABZORB), outfit, sneaker, hoodie, streetwear.
- Nederlands: gewone kleuren en materialen (zwart, grijs, crème, suède, leer), tussenzool, neus, hiel, veters, tong, bovenwerk, demping, joggingbroek.
- Samenstellingen aan elkaar of met een streepje: Air-demping, jaren 90-look, rubberen zool.
- Niet gebruiken: stijve vertaaltaal, reclametaal, "silhouet", "tijdloos", "kleurstelling", "garderobe", "moeiteloos", "must-have", "ultiem", "statement", "perfect voor", lange gedachtestreepjes, puntkomma's, uitroeptekens, schaarste, prijzen, levering, beloftes over comfort, namen van platforms.

Goede voorbeelden van body:
"De Nike Air Max 1 Dirty Denim heeft een vintage look, alsof je hem al jaren hebt. Hij is gemaakt van suède en denim in verschillende tinten blauw, met platte katoenen veters en een tweede, geborduurde Swoosh op de neus."
"De vergeelde tussenzool en gum zool maken het af. Draag hem met denim of een simpele workwear outfit."

"Met Essentials maakt Jerry Lorenzo de rustige stijl van Fear of God geschikt voor elke dag. De hoodie is het bekendste item van het merk."
"Stretch Limo is de naam voor diep zwart. Deze hoodie is van zachte fleece, met een klein logo op de borst. Draag hem met de bijpassende joggingbroek of gewoon op een jeans."`;

const SCHEMA = {
  type: "object",
  properties: {
    body: { type: "array", items: { type: "string" } },
    fit: { type: "string" },
    material: { type: "string" }
  },
  required: ["body", "fit", "material"],
  additionalProperties: false
};

export function createDutchWriter({ apiKey = process.env.ANTHROPIC_API_KEY } = {}) {
  const client = new Anthropic({ apiKey });
  const usage = { input: 0, output: 0, calls: 0 };

  async function write(title, englishHtml, storeName, problems = []) {
    const response = await client.beta.messages.create({
      model: MODEL,
      max_tokens: 16000,
      betas: ["server-side-fallback-2026-07-01"],
      fallbacks: "default",
      output_config: { effort: "medium", format: { type: "json_schema", schema: SCHEMA } },
      system: SYSTEM.split("{store}").join(storeName),
      messages: [
        {
          role: "user",
          content:
            `Product: ${title}\n\n${englishHtml}` +
            (problems.length ? `\n\nYour previous version had these problems, fix them: ${problems.join("; ")}` : "")
        }
      ]
    });

    usage.calls += 1;
    usage.input += response.usage?.input_tokens || 0;
    usage.output += response.usage?.output_tokens || 0;

    if (response.stop_reason === "refusal") throw new Error("Claude declined");
    if (response.stop_reason === "max_tokens") throw new Error("Claude ran out of tokens");

    return JSON.parse(response.content.filter((b) => b.type === "text").map((b) => b.text).join(""));
  }

  return {
    async translate(title, englishHtml, storeName) {
      let text = await write(title, englishHtml, storeName);
      let problems = dutchProblems(text, englishHtml);

      if (problems.length) {
        text = await write(title, englishHtml, storeName, problems);
        problems = dutchProblems(text, englishHtml);
      }

      return { text, problems };
    },
    cost: () => ({
      ...usage,
      usd: Math.round(((usage.input * PRICE_IN + usage.output * PRICE_OUT) / 1e6) * 100) / 100
    })
  };
}

const SCOPES = `{ currentAppInstallation { accessScopes { handle } } }`;

const PRODUCTS = `
  query dutchProducts($after: String) {
    products(first: 100, after: $after, query: "status:active") {
      pageInfo { hasNextPage endCursor }
      nodes {
        id title handle
        description(truncateAt: 20)
        translations(locale: "nl") { key outdated }
      }
    }
  }
`;

// The digest ties the translation to this exact English text.
const SOURCE = `
  query source($id: ID!) {
    translatableResource(resourceId: $id) { translatableContent { key value digest } }
  }
`;

const REGISTER = `
  mutation dutch($id: ID!, $translations: [TranslationInput!]!) {
    translationsRegister(resourceId: $id, translations: $translations) { userErrors { field message } }
  }
`;

/*
 * graphql(query, variables) answers with the response's `data`.
 * Dry unless apply: writes the texts, but changes nothing in Shopify.
 */
export async function translateStore({ graphql, storeName, apply = false, max = MAX_PER_RUN, writer }) {
  const report = { storeName, apply, missing: 0, written: [], skipped: [], failed: [], cost: null };

  // Without the permission every read below fails; say so instead of failing the run.
  const granted = (await graphql(SCOPES)).currentAppInstallation.accessScopes.map((s) => s.handle);
  const lacking = ["read_translations", "write_translations"].filter((s) => !granted.includes(s));
  if (lacking.length) return { ...report, status: `the store's app lacks ${lacking.join(" and ")}` };

  const todo = [];

  for (let after = null; ; ) {
    const { products } = await graphql(PRODUCTS, { after });

    for (const p of products.nodes) {
      if (!String(p.description || "").trim()) continue;
      const dutch = (p.translations || []).find((t) => t.key === "body_html");
      if (!dutch || dutch.outdated) todo.push(p);
    }

    if (!products.pageInfo.hasNextPage) break;
    after = products.pageInfo.endCursor;
  }

  report.missing = todo.length;
  if (!todo.length) return report;
  if (!writer) return { ...report, status: "no ANTHROPIC_API_KEY" };

  report.skipped = todo.slice(max).map((p) => ({ handle: p.handle, reason: `run limit of ${max}` }));

  for (const product of todo.slice(0, max)) {
    try {
      const source = (await graphql(SOURCE, { id: product.id })).translatableResource?.translatableContent.find(
        (c) => c.key === "body_html"
      );
      if (!source?.value) {
        report.skipped.push({ handle: product.handle, reason: "no English text to translate" });
        continue;
      }

      const { text, problems } = await writer.translate(product.title, source.value, storeName);
      if (problems.length) {
        report.failed.push({ handle: product.handle, reason: problems.join("; ") });
        continue;
      }

      if (apply) {
        const result = await graphql(REGISTER, {
          id: product.id,
          translations: [
            {
              locale: "nl",
              key: "body_html",
              value: renderDutch(text, source.value),
              translatableContentDigest: source.digest
            }
          ]
        });
        const errors = result.translationsRegister.userErrors;
        if (errors.length) throw new Error(errors.map((e) => e.message).join("; "));
      }

      report.written.push({ handle: product.handle, body: text.body, fit: text.fit });
    } catch (error) {
      report.failed.push({ handle: product.handle, reason: error.message });
    }
  }

  report.cost = writer.cost();
  return report;
}
