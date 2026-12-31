import assert from "node:assert/strict";
import fs from "node:fs";
import { chromium } from "playwright";
const [url, file]=process.argv.slice(2),data=JSON.parse(fs.readFileSync(file,"utf8"));
assert.equal(Object.keys(data.rows).length,341);
for(const [path,r] of Object.entries(data.rows)){const complete=["A","B","C"].every(x=>path.includes(x));assert.equal(r.completed,complete);assert.equal(r.manifest,complete?"ABC":"-")}
assert.equal(data.fixed_evidence.cases,9362);assert.equal(data.fixed_evidence.steps,45474);
for(const mode of ["t","s"]){assert.equal(Object.keys(data.fixed[mode]).length,4681);for(const [path,views] of Object.entries(data.fixed[mode])){
 assert.match(path,/^[0-7]{0,4}$/);assert.equal(views.last===null,path.length===0);
 for(const [view,row] of Object.entries(views)){if(!row)continue;const lines=row.receipt.split("\n");const step=view==="flush"?path.length:path.length-1;
 assert.ok(lines.every(line=>line.startsWith("FIXED|"+mode+"|p"+path+"|"+step+"|")));assert.equal(lines.at(-1).split("|").at(-1),String(row.active));
 }}
}
const browser=await chromium.launch({headless:true});try{for(const viewport of [{width:1280,height:800},{width:390,height:844}]){const page=await browser.newPage({viewport});const errors=[],requests=[];page.on("pageerror",e=>errors.push(String(e)));page.on("request",r=>requests.push(r.url()));await page.goto(url);await page.getByText("Initial native checkpoint",{exact:true}).waitFor();
 const check=async prefix=>{assert.equal(await page.locator("#receipt").textContent(),data.rows[prefix].receipt);assert.equal(await page.locator("#state").textContent(),data.rows[prefix].completed?"Complete":"Waiting");assert.deepEqual(await page.locator("#manifest span").allTextContents(),data.rows[prefix].manifest==="-"?["Not available"]:["A","B","C"]);assert.equal(await page.locator("#history li").count(),prefix.length)};
 for(const sequence of ["ABC","CBA","AABC","XABC","XXAA","ABCX","ABAX"]){let prefix="";await check(prefix);for(const op of sequence){await page.locator('[data-op="'+op+'"]').click();prefix+=op;await check(prefix)}if(prefix.length===4)assert.equal(await page.locator("[data-op=A]").isEnabled(),false);await page.getByRole("button",{name:"Back one event"}).click();prefix=prefix.slice(0,-1);await check(prefix);await page.getByRole("button",{name:"Reset sequence"}).click();await check("")}
 const compareFixed=async (mode,path,flush=false)=>{const row=data.fixed[mode][path][flush?"flush":"last"];
  assert.equal(await page.locator("#fixed-active").textContent(),String(row?.active??0));assert.equal(await page.locator("#fixed-marks").textContent(),row?.watermarks.length?row.watermarks.join(", "):"None");
  assert.equal(await page.locator("#fixed-receipt").textContent(),row?.receipt??"No step selected; initial operator state.");
  const rows=await page.locator("#fixed-summaries tr").evaluateAll(tr=>tr.map(r=>Array.from(r.cells,c=>c.textContent)));assert.deepEqual(rows,(row?.summaries??[]).map(s=>[s.key,String(s.start),String(s.end),String(s.count),String(s.sum)]));assert.equal(await page.locator("#fixed-history li").count(),path.length);
 };
 for(const mode of ["t","s"]){await page.locator("#mode-"+mode).click();for(const sequence of ["","0563","6502","4117","7750","1342","3215"]){
  let prefix="";await compareFixed(mode,prefix);for(const code of sequence){await page.locator('[data-fixed="'+code+'"]').click();prefix+=code;await compareFixed(mode,prefix)}
  if(prefix.length===4)assert.equal(await page.locator('[data-fixed="0"]').isEnabled(),false);
  await page.locator("#fixed-flush").click();await compareFixed(mode,prefix,true);await page.locator("#fixed-flush").click();await compareFixed(mode,prefix);
  if(prefix.length){await page.locator("#fixed-undo").click();prefix=prefix.slice(0,-1);await compareFixed(mode,prefix);await page.locator("#fixed-reset").click();await compareFixed(mode,"")}
 }}
 assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+2),true);assert.deepEqual(errors,[]);assert.ok(requests.every(r=>r.startsWith(new URL(url).origin)));await page.close();}}finally{await browser.close()}
console.log("Native 341 checkpoint prefixes and 9362 fixed-window histories, exact receipt binding, both modes and viewports verified.");
