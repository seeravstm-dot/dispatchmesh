const assert=require("node:assert/strict");
const fs=require("node:fs");
const vm=require("node:vm");
class Element {
  children=[]; handlers={}; value=""; textContent="";
  append(...values){this.children.push(...values);}
  replaceChildren(...values){this.children=values;}
  addEventListener(name,fn){this.handlers[name]=fn;}
}
const elements=Object.fromEntries(["status","cards","shipment","examples","detail","lookup"].map(k=>[k,new Element()]));
const shipment={shipment:"EXAMPLE-01",state:"delivered",authority:"carrier",due:1800000000,flags:["terminal_conflict"],sources:{carrier:{status:"delivered",happened:1800000100,seq:2}}};
const results={"/api/summary":{as_of:1800000000,counts:{shipments:1,journal_events:4},examples:[shipment]},
  "/api/shipment?id=EXAMPLE-01":shipment,
  "/api/timeline?id=EXAMPLE-01":{events:[{source:"carrier",status:"delivered",happened:1800000100,event_id:"e1"}]}};
vm.runInNewContext(fs.readFileSync("dispatchmesh/static/app.js","utf8"),{
  document:{getElementById:id=>elements[id],createElement:()=>new Element()},
  fetch:async url=>({ok:Boolean(results[url]),status:results[url]?200:404,json:async()=>results[url]})
});
setImmediate(()=>{
  assert.match(elements.status.textContent,/Срез на/);
  assert.equal(elements.cards.children.length,6);
  elements.examples.children[0].children[0].handlers.click();
  setImmediate(()=>{
    assert.match(elements.detail.children[0].textContent,/EXAMPLE-01/);
    assert.match(elements.detail.children[4].textContent,/Последние события/);
    console.log("Dashboard JS smoke test passed");
  });
});
