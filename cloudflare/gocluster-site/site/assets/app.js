/* GoCluster site — progressive enhancement only. Every page is fully readable without JS. */
(function(){
  "use strict";
  var d=document;
  d.documentElement.classList.add("js");
  function $(s,c){return (c||d).querySelector(s)}
  function $$(s,c){return Array.prototype.slice.call((c||d).querySelectorAll(s))}

  /* toast + copy */
  var toast=d.createElement("div");toast.className="toast";toast.setAttribute("role","status");d.body.appendChild(toast);
  var tt;function say(m){toast.textContent=m;toast.classList.add("show");clearTimeout(tt);tt=setTimeout(function(){toast.classList.remove("show")},1800)}
  function legacyCopy(t){
    var a=d.createElement("textarea");a.value=t;a.setAttribute("readonly","");a.style.position="fixed";a.style.top="-1000px";
    d.body.appendChild(a);a.select();var ok=false;try{ok=d.execCommand("copy")}catch(e){}a.remove();return ok;
  }
  function copyText(t){
    if(navigator.clipboard&&window.isSecureContext){
      return navigator.clipboard.writeText(t).then(function(){return true},function(){return legacyCopy(t)});
    }
    return Promise.resolve(legacyCopy(t));
  }
  function flash(b,ok){
    var lbl=b.querySelector("span")||b, old=b.getAttribute("data-label")||lbl.textContent;
    b.setAttribute("data-label",old);
    lbl.textContent=ok?"Copied!":"Press Ctrl+C";
    b.classList.add(ok?"copied":"copyfail");
    clearTimeout(b._t);b._t=setTimeout(function(){lbl.textContent=old;b.classList.remove("copied","copyfail")},1800);
  }
  d.addEventListener("click",function(e){
    var b=e.target.closest("[data-copy]");if(!b)return;
    var src=b.getAttribute("data-copy"),txt=src,el=null;
    if(src.charAt(0)==="#"){el=$(src);if(el){var ws=el.querySelectorAll(".w");if(ws.length){txt=Array.prototype.map.call(ws,function(w){return w.textContent.trim()}).join("\n")}else{var pr=el.querySelector("pre");txt=(pr||el).innerText}}else{txt=""}}
    txt=txt.trim();
    copyText(txt).then(function(ok){
      flash(b,ok);
      say(ok?"Copied to clipboard":"Copy blocked here. Select the text and press Ctrl+C.");
      if(!ok&&el&&window.getSelection){var r=d.createRange();r.selectNodeContents(el);var sel=getSelection();sel.removeAllRanges();sel.addRange(r)}
    });
  });

  /* mobile nav */
  var tog=$(".nav-toggle");
  if(tog){tog.addEventListener("click",function(){var n=$(".nav");var o=n.classList.toggle("open");tog.setAttribute("aria-expanded",o)})}

  /* reveal on scroll */
  if("IntersectionObserver" in window){
    var io=new IntersectionObserver(function(es){es.forEach(function(en){if(en.isIntersecting){en.target.classList.add("in");io.unobserve(en.target)}})},{rootMargin:"0px 0px -8% 0px"});
    $$(".reveal").forEach(function(el){io.observe(el)});
  }else{$$(".reveal").forEach(function(el){el.classList.add("in")})}

  /* tabs (generic) */
  $$("[role=tablist]").forEach(function(list){
    var tabs=$$("[role=tab]",list);
    function sel(t){tabs.forEach(function(x){var on=x===t;x.setAttribute("aria-selected",on);x.tabIndex=on?0:-1;var p=d.getElementById(x.getAttribute("aria-controls"));if(p)p.hidden=!on})}
    tabs.forEach(function(t,i){
      t.addEventListener("click",function(){sel(t)});
      t.addEventListener("keydown",function(e){var k=e.key,j=-1;if(k==="ArrowRight")j=(i+1)%tabs.length;if(k==="ArrowLeft")j=(i-1+tabs.length)%tabs.length;if(j>-1){tabs[j].focus();sel(tabs[j])}});
    });
  });

  /* hero live terminal */
  var term=$("#live-spots");
  if(term){
    var POOL=[
      ["W3LPL","7012.0","JA1XYZ","CW 18 dB","h","PM95","V"],
      ["DL1ABC","14023.4","K1ABC","CW 24 dB","h","FN42","V"],
      ["KM3T-#","7018.2","G3XYZ","CW 19 dB","w","IO91","C"],
      ["VE7CC","14074.0","ZL2ABC","FT8 -12 dB","l","RF70","P"],
      ["N2WQ","21031.0","F5ABC","CW 28 dB","h","JN18","V"],
      ["K1TTT-#","3525.5","EA8XYZ","CW 14 dB","w","IL18","P"],
      ["JA1DEF","18075.5","VK2ABC","CW 11 dB","l","QF56","P"],
      ["W1AW","14195.0","9M2ABC","USB","p","OJ03","S"],
      ["G4ABC","28074.0","PY2ABC","FT8 -7 dB","h","GG66","V"],
      ["AA4VV","10106.5","5B4ABC","CW 16 dB","w","KM64","?"],
      ["OH6BG","50313.0","W5ABC","FT8 -15 dB","l","EM10","P"],
      ["K9CT","1826.5","EI7ABC","CW 9 dB","p","IO51","S"],
      ["WZ7I","14014.2","UA9ABC","CW 21 dB","w","MO05","C"],
      ["N4ZR","7074.0","CE3ABC","FT8 -18 dB","l","FF46","P"]
    ];
    var SYM={h:">",w:"=",l:"<",p:"-"};
    var FILTERS={
      all:{rule:"> PASS RULE 0 MODE=CW,LSB,USB,FT8,RTTY",fn:function(){return true}},
      contest:{rule:"> PASS RULE 0 BAND=HFCONTEST AND MODE=CW",fn:function(s){var f=+s[1];return /^CW/.test(s[3])&&!(f>10000&&f<10200)&&!(f>18000&&f<18200)&&!(f>24800&&f<25000)&&f<30000}},
      nearby:{rule:"> PASS RULE 0 NEARBY",fn:function(s){return /^(W|K|N|AA|VE|WZ)/.test(s[0])}},
      path:{rule:"> PASS RULE 0 PATH=HIGH",fn:function(s){return s[4]==="h"}},
      ft8:{rule:"> PASS RULE 0 MODE=FT8 AND PATH=HIGH,MEDIUM",fn:function(s){return /^FT8/.test(s[3])&&(s[4]==="h"||s[4]==="w")}}
    };
    var cur="all",idx=0,ruleEl=$("#live-rule");
    function row(s){
      var li=d.createElement("li");li.className="spot";
      var t=new Date();var z=("0"+t.getUTCHours()).slice(-2)+("0"+t.getUTCMinutes()).slice(-2)+"Z";
      li.innerHTML='<span>DX de</span><span class="sp">'+(s[0]+":").padEnd(9," ")+'</span><span class="fq">'+s[1].padStart(8," ")+'</span><span class="dx">'+s[2].padEnd(7," ")+'</span><span class="md">'+s[3].padEnd(10," ")+'</span><span class="ph ph-'+s[4]+'">'+SYM[s[4]]+'</span><span>'+s[5]+'</span><span class="cf cf-'+(s[6]==="?"?"q":s[6])+'">'+s[6]+'</span><span>'+z+'</span>';
      return li;
    }
    function push(){
      var tries=0,s;
      do{s=POOL[idx++%POOL.length];tries++}while(!FILTERS[cur].fn(s)&&tries<POOL.length);
      if(!FILTERS[cur].fn(s))return;
      term.insertBefore(row(s),term.firstChild);
      while(term.children.length>6)term.removeChild(term.lastChild);
    }
    function reset(){term.innerHTML="";ruleEl.textContent=FILTERS[cur].rule;for(var i=0;i<6;i++)push()}
    $$("[data-filter]").forEach(function(b){b.addEventListener("click",function(){cur=b.getAttribute("data-filter");$$("[data-filter]").forEach(function(x){x.setAttribute("aria-pressed",x===b)});reset()})});
    reset();
    var reduce=window.matchMedia&&matchMedia("(prefers-reduced-motion: reduce)").matches;
    if(!reduce)setInterval(function(){if(!d.hidden)push()},2400);
  }

  /* spot-line anatomy */
  var anat=$("#anatomy");
  if(anat){
    var info={
      spotter:["Spotter","Source","The skimmer or operator who heard the station. Skimmer callsigns carry a -# suffix, so you can tell machine spots from human ones at a glance."],
      freq:["Frequency","Calibrated","Reported in kHz. Skimmer frequencies are averaged to 10 Hz precision and corrected for known receiver skew before delivery."],
      dx:["DX Callsign","Reported","The station being spotted. GoCluster can check reports and repair likely busted calls."],
      mode:["Mode & Signal","Per-mode","Mode plus signal-to-noise ratio as reported. You can filter on a per-mode minimum SNR so weak-signal FT8 and strong CW are judged fairly."],
      path:["Path Reliability Hint","Station-aware","A live hint for your own Maidenheadgrid and receive-noise class (SET NOISE). > Favorable, = Workable, < Weak, - Poor, # Closed. Blank means not enough evidence yet."],
      grid:["DX Grid","Located","The Maidenhead locator for the DX station, used for proximity filters and path estimates. It only changes when the callsign itself is corrected."],
      conf:["Confidence Tag","Explainable","Callsign confidence labels describe the current or retained classification; they are not calibrated correctness probabilities. V and P do not guarantee multiple supporters of the displayed call."],
      time:["UTC Time","Standard","Time of the spot in UTC. The shipped ordinary-text layout is 76 characters and can be configured."]
    };
    info.path[2]=info.path[2].replace("Maidenheadgrid","Maidenhead grid");
    var btns=$$("button",anat),ex=$("#anatomy-explain");
    function show(k){var v=info[k];ex.innerHTML='<h3>'+v[0]+' <span class="tag">'+v[1]+'</span></h3><p>'+v[2]+'</p>';btns.forEach(function(b){b.setAttribute("aria-pressed",b.getAttribute("data-k")===k)})}
    btns.forEach(function(b){b.addEventListener("click",function(){show(b.getAttribute("data-k"))})});
    show("path");
  }

  /* filter builder — GO-dialect syntax per the GoCluster README.
     Every group is multi-select. SOURCE: neither or both = all sources; both are written
     explicitly as SOURCE=HUMAN,SKIMMER, the way GoCluster writes its own defaults. */
  var bld=$("#builder");
  if(bld){
    var EXP={WARC:"30m, 17m, 12m",HFCONTEST:"160m, 80m, 40m, 20m, 15m, 10m",HF:"160m–10m incl. 60m and WARC",VHF:"6m, 4m, 2m, 1.25m",UHF:"70cm, 33cm, 23cm, 13cm",VHFUP:"all VHF and UHF bands"};
    var GROUPS=["band","mode","src","mod"];
    var NEEDS_GRID=["NEARBY","PATH=HIGH,MEDIUM"];
    function blank(){return {band:[],mode:[],src:[],mod:[]}}
    function preset(k){
      var st=blank(),name="";
      if(k==="contest"){st.band=["HFCONTEST"];st.mode=["CW"];st.src=["HUMAN","SKIMMER"];st.mod=["NEARBY"];name="CONTEST"}
      if(k==="pistol"){st.band=["HF"];st.mode=["CW","FT8"];st.mod=["PATH=HIGH,MEDIUM"];name="DX"}
      if(k==="pota"){st.band=["HF"];st.mode=["CW","LSB,USB"];st.src=["HUMAN"];st.mod=["EVENT=POTA,SOTA"];name="PARKS"}
      return {state:st,name:name};
    }
    var cur=preset("contest"),state=cur.state;
    $("#preset").value=cur.name;
    function ordered(g,arr){ // keep button order, independent of click order
      return $$('.opt[data-g="'+g+'"]',bld).map(function(o){return o.getAttribute("data-v")}).filter(function(v){return arr.indexOf(v)>-1});
    }
    function paint(){
      $$(".opt",bld).forEach(function(o){var g=o.getAttribute("data-g"),v=o.getAttribute("data-v");o.setAttribute("aria-pressed",String(state[g].indexOf(v)>-1))});
      var bands=ordered("band",state.band),modes=ordered("mode",state.mode),srcs=ordered("src",state.src),mods=ordered("mod",state.mod);
      var metas=bands.filter(function(b){return EXP[b]});
      $("#expands").textContent=!bands.length?"No band selected: every band passes.":(metas.length?metas.map(function(b){return b+" = "+EXP[b]}).join("  ·  "):"Single bands only.");
      $("#srcnote").textContent=srcs.length===1?(srcs[0]==="HUMAN"?"Human reports only.":"Skimmer (automated) reports only."):(srcs.length===2?"Both sources selected.":"Neither selected: both sources pass.");
      var parts=[];
      if(bands.length)parts.push("BAND="+bands.join(","));
      if(modes.length)parts.push("MODE="+modes.join(","));
      if(srcs.length)parts.push("SOURCE="+srcs.join(","));
      mods.forEach(function(m){parts.push(m)});
      var name=($("#preset").value||"").toUpperCase().replace(/[^A-Z0-9-]/g,"").slice(0,32);
      var lines=[];
      if(mods.some(function(m){return NEEDS_GRID.indexOf(m)>-1}))lines.push("SET GRID FN31PR");
      lines.push(parts.length?"PASS RULE 0 "+parts.join(" AND "):"RESET FILTER RULE 0");
      lines.push("SHOW FILTER RULE");
      if(name)lines.push("SAVE PRESET "+name);
      lines.push("RESUME");
      $("#cmds").textContent=lines.join("\n");
      var ll=$("#labLink");if(ll){var base=ll.getAttribute("href").split("#")[0];ll.setAttribute("href",base+"#try="+encodeURIComponent(lines.filter(function(l){return !/^SAVE PRESET/.test(l)}).join("\n")))}
      var gn=$("#gridnote");if(gn)gn.hidden=lines[0]!=="SET GRID FN31PR";
    }
    bld.addEventListener("click",function(e){
      var o=e.target.closest(".opt");
      if(o){
        var g=o.getAttribute("data-g"),v=o.getAttribute("data-v");
        if(GROUPS.indexOf(g)<0)return;
        var arr=state[g],i=arr.indexOf(v);
        if(i>-1)arr.splice(i,1);else arr.push(v);
        paint();return;
      }
      var r=e.target.closest("[data-recipe]");
      if(r){cur=preset(r.getAttribute("data-recipe"));state=cur.state;$("#preset").value=cur.name;paint()}
    });
    $("#preset").addEventListener("input",paint);
    paint();
  }
})();
/* Wide code blocks scroll sideways: make them reachable by keyboard. */
(function(){function mark(){Array.prototype.forEach.call(document.querySelectorAll("pre,.table-wrap"),function(p){if(p.scrollWidth>p.clientWidth+1){if(!p.hasAttribute("tabindex")){p.setAttribute("tabindex","0");if(!p.getAttribute("aria-label")&&p.tagName==="PRE")p.setAttribute("aria-label","Code, scrolls sideways")}}})}
if(document.readyState!=="loading")mark();else document.addEventListener("DOMContentLoaded",mark);window.addEventListener("resize",mark)})();
