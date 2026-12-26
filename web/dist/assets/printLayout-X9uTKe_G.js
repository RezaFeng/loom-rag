const a=t=>!Number.isFinite(t)||t<=0?0:Number(t.toFixed(3)),g=t=>`${a(t)}px`,b=t=>`${Number((a(t)/96).toFixed(4))}in`,p=t=>{const o=Number.parseFloat(t);return Number.isFinite(o)&&o>0?o:0},$=(t,o={})=>{var r;const i=(r=t.ownerDocument.defaultView)===null||r===void 0?void 0:r.getComputedStyle(t),n=i&&i.boxSizing!=="border-box"?["paddingLeft","paddingRight","borderLeftWidth","borderRightWidth"].reduce((e,s)=>e+p(i[s]),0):0,h=i&&i.boxSizing!=="border-box"?["paddingTop","paddingBottom","borderTopWidth","borderBottomWidth"].reduce((e,s)=>e+p(i[s]),0):0,d=p(i?.width||""),m=p(i?.height||"")||p(i?.minHeight||""),w=(d?d+n:0)||t.offsetWidth||o.width||t.getBoundingClientRect().width,c=(m?m+h:0)||t.offsetHeight||o.height||t.getBoundingClientRect().height;return{width:a(w),height:a(c)}},v=(t,o,r={})=>{const i=g(o.width),n=g(o.height),h=r.heightMode||"fixed";t.classList.add("viewer-print-page"),t.style.setProperty("--viewer-print-page-width",i),t.style.setProperty("--viewer-print-page-height",n),t.style.width=i,t.style.maxWidth="none",t.style.minHeight=n,h==="fixed"?(t.style.height=n,t.style.overflow="hidden"):(t.style.height="auto",t.style.overflow="visible")},x=({selector:t,width:o,height:r,heightMode:i="fixed",pages:n})=>{const h=g(o),d=g(r),m=i==="fixed"?`height:${d}!important;min-height:${d}!important;overflow:hidden!important;`:`height:auto!important;min-height:${d}!important;overflow:visible!important;`,w=i==="fixed"&&n&&n.length>1&&n.every(e=>Number.isFinite(e.width)&&e.width>0&&Number.isFinite(e.height)&&e.height>0)&&n.some(e=>a(e.width)!==a(o)||a(e.height)!==a(r))?n:[],c=w.map((e,s)=>{const f=`file-viewer-print-page-${s}`,u=g(e.width),l=g(e.height);return`
      @page ${f} { size: ${u} ${l}; margin: 0; }
      @media print {
        ${t}[data-viewer-print-page-index="${s}"] {
          page: ${f}; width: ${u}!important; height: ${l}!important; min-height: ${l}!important;
        }
      }
    `}).join("");return`
    @page { size: ${b(o)} ${b(r)}; margin: 0; }
    @media print {
      html, body {
        width: ${h};
        min-width: ${h};
        margin: 0 !important;
        padding: 0 !important;
        min-height: 0 !important;
        background: #ffffff !important;
      }
      .viewer-export-shell,
      .viewer-export-content {
        width: ${h} !important;
        min-height: 0 !important;
        margin: 0 !important;
        padding: 0 !important;
      }
      ${t} {
        width: ${h}!important;
        max-width: none!important;
        ${m}
        margin: 0!important;
        box-shadow: none!important;
        border: 0!important;
        break-after: page;
        page-break-after: always;
      }
      ${t}:last-child {
        break-after: auto;
        page-break-after: auto;
      }
    }
    ${c}
    ${w.length?`@media print {
      html, body, .viewer-export-shell, .viewer-export-content {
        width: auto!important; min-width: 0!important; max-width: none!important;
      }
    }`:""}
  `};export{v as a,x as b,g as f,$ as g};
