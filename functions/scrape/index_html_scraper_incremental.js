const fs = require("fs").promises;
const path = require("path");
const axios = require("axios");
const https = require("https");
// 接続を使い回して(keep-alive)サーバー側の接続負荷を減らす。gzip圧縮も受け付ける
axios.defaults.httpsAgent = new https.Agent({ keepAlive: true, maxSockets: 1 });
axios.defaults.headers.common["User-Agent"] = "Mozilla/5.0 (compatible; personal-research-scraper)";
axios.defaults.headers.common["Accept-Encoding"] = "gzip, deflate";
axios.defaults.timeout = 30000;
const fsSync = require("fs");
const STOP_FILE = path.join(__dirname, "STOP_SCRAPE");
// ブロックの兆候(403/429/503)が出たら、全プロセスを止める(STOP_SCRAPEを作る)
const tripBreaker = (status) => {
  if ([403, 429, 503].includes(status)) {
    fsSync.writeFileSync(STOP_FILE, `HTTP ${status} at ${new Date().toISOString()}\n`);
    console.error(`!! HTTP ${status}: ブロックの兆候。全プロセスを停止する`);
    process.exit(2);
  }
};
const cheerio = require("cheerio");
const iconv = require("iconv-lite");

// サイト側の文字コードが変わったため、metaのcharsetを見て切り替える(旧: EUC-JP / 現在: UTF-8)
const decodeHtml = (data) => {
  const buf = Buffer.from(data);
  const head = buf.slice(0, 4000).toString("latin1").toLowerCase();
  return iconv.decode(buf, head.includes("euc-jp") ? "EUC-JP" : "utf-8");
};
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms * (0.7 + Math.random() * 0.6)));  // ±30%のばらつき

const fetchRaceIdsByDate = async (dateString) => {
  const url = `https://db.netkeiba.com/race/list/${dateString}/`;
  try {
    const response = await axios.get(url, { responseType: "arraybuffer" });
    const html = decodeHtml(response.data);
    const $ = cheerio.load(html);
    const raceIds = [];
    $('a[href*="/race/"]').each((_i, el) => {
      const href = $(el).attr("href");
      const match = href.match(/\/race\/(\d{12})\//);
      if (match && match[1] && !raceIds.includes(match[1])) {
        raceIds.push(match[1]);
      }
    });
    return raceIds;
  } catch (error) {
    if (error.response) tripBreaker(error.response.status);
    if (error.response && error.response.status === 404) return [];
    console.error(`[Error] fetchRaceIdsByDate(${dateString}): ${error.message}`);
    return [];
  }
};

// レースページを取得し、広告・ナビ等を除去したクリーン HTML を返す
const fetchRaceHtml = async (raceId) => {
  const url = `https://db.netkeiba.com/race/${raceId}/`;
  try {
    const response = await axios.get(url, { responseType: "arraybuffer" });
    const html = decodeHtml(response.data);
    const $ = cheerio.load(html);

    // レースデータが存在しない場合は null を返す
    if ($(".race_table_01").length === 0) return null;

    // 広告・ナビ・スクリプト等の不要要素を削除
    $("script, style, link, iframe, noscript").remove();
    $("header, footer, nav").remove();
    $(".genre_menu, .race_deta_menu, .race_num").remove();
    $('[id^="div-gpt-ad-"]').remove();
    $(".gam_ad, .gam_ad_raceside01").remove();
    $(".diary_snap_write_box, .master_course_infoText01, .master_course_infoText02").remove();
    $("#Race_Note_Form, #side").remove(); // LapTimeArea(ラップ)は残す(後から使うため)

    return $.html();
  } catch (error) {
    if (error.response) tripBreaker(error.response.status);
    console.error(`[Error] fetchRaceHtml(${raceId}): ${error.message}`);
    return null;
  }
};

/**
 * 増分スクレイパー: 指定期間のレース結果を、既存データとは別のフォルダに生HTMLで保存する(既存データは触らない)。
 * 使い方: node index_html_scraper_incremental.js <開始YYYYMMDD> <終了YYYYMMDD> [待ち時間ms=2000] [出力フォルダ=raceRawHtmlData_new]
 * 再開可能(取得済みIDはスキップ)。統合・パースは、ループを止めてから行う。
 */
const run = async () => {
  const [start, end, delayArg, outArg] = process.argv.slice(2);
  if (!start || !end) { console.log("usage: node index_html_scraper_incremental.js START END [delay] [outdir]"); return; }
  const delay = parseInt(delayArg || "2000", 10);
  const outputDir = path.join(__dirname, outArg || "raceRawHtmlData_new");
  await fs.mkdir(outputDir, { recursive: true });
  const have = new Set((await fs.readdir(outputDir)).filter((f) => f.endsWith(".html")).map((f) => f.slice(0, -5)));
  const toDate = (s) => new Date(+s.slice(0, 4), +s.slice(4, 6) - 1, +s.slice(6, 8));
  for (let d = toDate(start); d <= toDate(end); d.setDate(d.getDate() + 1)) {
    const ds = `${d.getFullYear()}${String(d.getMonth() + 1).padStart(2, "0")}${String(d.getDate()).padStart(2, "0")}`;
    if (fsSync.existsSync(STOP_FILE)) { console.log("STOP_SCRAPEあり。停止"); return; }
    const ids = await fetchRaceIdsByDate(ds);
    await sleep(delay);
    const todo = ids.filter((id) => !have.has(id) && id.slice(4, 6) !== "65");  // ばんえい(65)は学習対象外なので取らない
    console.log(`${ds}: ${ids.length}レース中 ${todo.length}件を取得`);
    for (const id of todo) {
      if (fsSync.existsSync(STOP_FILE)) { console.log("STOP_SCRAPEあり。停止"); return; }
      const html = await fetchRaceHtml(id);
      if (html) { console.log("  saved", id, Date.now() % 100000); await fs.writeFile(path.join(outputDir, `${id}.html`), html, "utf-8"); have.add(id); }
      else console.log(`  データなし: ${id}`);
      await sleep(delay);
    }
  }
  console.log("完了");
};
run();
