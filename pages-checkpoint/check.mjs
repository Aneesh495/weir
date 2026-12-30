import assert from "node:assert/strict";
import fs from "node:fs";
import { chromium } from "playwright";
const [url, file]=process.argv.slice(2),data=JSON.parse(fs.readFileSync(file,"utf8"));
assert.equal(Object.keys(data.rows).length,341);
for(const [path,r] of Object.entries(data.rows)){const complete=["A","B","C"].every(x=>path.includes(x));assert.equal(r.completed,complete);assert.equal(r.manifest,complete?"ABC":"-")}
const browser=await chromium.launch({headless:true});try{for(const viewport of [{width:1280,height:800},{width:390,height:844}]){const page=await browser.newPage({viewport});const errors=[],requests=[];page.on("pageerror",e=>errors.push(String(e)));page.on("request",r=>requests.push(r.url()));await page.goto(url);await page.getByText("Initial native checkpoint",{exact:true}).waitFor();
 const check=async prefix=>{assert.equal(await page.locator("#receipt").textContent(),data.rows[prefix].receipt);assert.equal(await page.locator("#state").textContent(),data.rows[prefix].completed?"Complete":"Waiting");assert.deepEqual(await page.locator("#manifest span").allTextContents(),data.rows[prefix].manifest==="-"?["Not available"]:["A","B","C"]);assert.equal(await page.locator("#history li").count(),prefix.length)};
 for(const sequence of ["ABC","CBA","AABC","XABC","XXAA","ABCX","ABAX"]){let prefix="";await check(prefix);for(const op of sequence){await page.locator('[data-op="'+op+'"]').click();prefix+=op;await check(prefix)}if(prefix.length===4)assert.equal(await page.locator("[data-op=A]").isEnabled(),false);await page.getByRole("button",{name:"Back one event"}).click();prefix=prefix.slice(0,-1);await check(prefix);await page.getByRole("button",{name:"Reset sequence"}).click();await check("")}
 assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+2),true);assert.deepEqual(errors,[]);assert.ok(requests.every(r=>r.startsWith(new URL(url).origin)));await page.close();}}finally{await browser.close()}
console.log("Native 341-prefix table, representative completion/repeat/unknown/reset/undo and both viewports verified.");
