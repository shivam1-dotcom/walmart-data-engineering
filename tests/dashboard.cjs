/* Run after python -m retail sample. Optional test dependency: playwright-core and Chrome. */
"use strict";
const {chromium} = require("playwright-core");
const assert = require("node:assert/strict");
const fs = require("node:fs/promises");
const path = require("node:path");
const {pathToFileURL} = require("node:url");

async function verify() {
  const browser = await chromium.launch({executablePath:process.env.CHROME_PATH, headless:true});
  const snapshots = process.env.RETAIL_SCREENSHOTS;
  const issues = [];
  const check = async (page, view, width) => {
    const extra = await page.evaluate(()=>document.documentElement.scrollWidth - window.innerWidth);
    assert.equal(extra,0,view+" overflow at "+width);
    assert.equal(await page.locator("select:not([aria-label])").evaluateAll(
      inputs=>inputs.filter(input=>!input.labels.length).length),0);
    if (snapshots && [390,1366].includes(width)) {
      await fs.mkdir(snapshots,{recursive:true});
      const name = (view==="sales"?"sales-overview":view)+(width===390?"-mobile":"")+".png";
      await page.screenshot({path:path.join(snapshots,name),fullPage:true});
    }
  };
  try {
    const page = await browser.newPage({acceptDownloads:true,offline:true});
    page.on("pageerror",e=>issues.push(e.message));
    page.on("request",req=>{if (!req.url().startsWith("file:")) issues.push("External request");});
    await page.goto(pathToFileURL(path.resolve("data/generated/retail-sales.html")).href);
    const kpi = i=>page.locator("#metrics b").nth(i).textContent();
    assert.equal(await kpi(0),"$829,283.04");
    assert.equal(await kpi(1),"$233,173.85");
    assert.equal(await kpi(2),"18,806");
    for (const width of [320,390,550,690,768,900,1024,1366]) {
      await page.setViewportSize({width,height:960});
      for (const view of ["sales","profit","pipeline"]) {
        await page.click("#"+view+"-nav");
        await check(page,view,width);
      }
    }
    const sample=JSON.parse(await fs.readFile("dashboard/sample.json","utf8"));
    assert.ok((await page.textContent("#stages")).includes(sample.counts.test+" tests passed"));
    assert.equal(await page.locator("#source-tables tr").count(),7);
    assert.equal(await page.textContent("#health-flag"),"Reconciled");
    await page.click("#sales-nav");
    await page.locator("#chart button").nth(10).focus();
    await page.keyboard.press("Enter");
    assert.equal(await kpi(0),"$122,768.11");
    assert.equal(await page.locator(".month[aria-pressed=true]:focus").count(),1);
    await page.selectOption("#region","West");
    await page.selectOption("#store","10");
    await page.selectOption("#channel","pickup");
    await page.click("#by-units");
    assert.equal(await page.getAttribute("#by-units","aria-pressed"),"true");
    const wait = page.waitForEvent("download");
    await page.click("#export");
    const download=await wait;
    assert.equal(download.suggestedFilename(),"retail-2025-11.csv");
    const csv=await fs.readFile(await download.path(),"utf8");
    const records=csv.trim().split("\r\n");
    assert.equal(records.length,2);
    assert.match(records[1],/^2025,11,10,"Seattle","WA","West","pickup"/);
    assert.equal(Number(records[1].split(",")[8]), Number((await kpi(0)).replace(/[$,]/g,"")));
    assert.doesNotMatch(csv,/email|customer_id/);
    await page.click("#clear");
    assert.equal(await kpi(0),"$829,283.04");
    await page.click("#profit-nav");
    assert.equal(await kpi(0),"$233,173.85");
    assert.equal(await kpi(1),"28.1%");
    assert.equal(await page.locator("#category-profit tr").count(),8);
    if (process.argv[2]) {
      await page.goto(pathToFileURL(path.resolve(process.argv[2])).href);
      assert.equal(await kpi(0),"$83.50");
      await page.click("#profit-nav");
      await page.locator(".month").nth(8).click();
      assert.equal(await kpi(0),"-$2.50");
      assert.ok(await page.locator(".negative").count());
      await page.selectOption("#region","Northeast");
      assert.ok(await page.isVisible("#empty"));
      assert.ok(await page.isDisabled("#export"));
      await page.click("#clear");
      assert.equal(await page.isVisible("#empty"),false);
    }
    // Exercise a formula-like label via the same standalone HTML renderer.
    const fixture = await fs.readFile("data/generated/retail-sales.html","utf8");
    await page.setContent(fixture.replace('"city":"Seattle"', '"city":"=1+1"'));
    await page.selectOption("#store","10");
    const safeExport=page.waitForEvent("download");
    await page.click("#export");
    const guarded=await fs.readFile(await (await safeExport).path(),"utf8");
    assert.ok(guarded.includes('"\'=1+1"'));
    assert.deepEqual(issues,[]);
    console.log("Offline UI checks passed at eight widths, including export and keyboard filters.");
  } finally {
    await browser.close();
  }
}

verify().catch(error=>{console.error(error);process.exitCode=1;});
