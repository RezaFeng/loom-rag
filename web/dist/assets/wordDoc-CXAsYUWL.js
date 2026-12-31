import{b as X,u as J,e as K,f as Q,M as Y,x as ee,G as I,A as te}from"./FileViewerPane-BVHITe04.js";import{a as oe,f as q,b as ne}from"./printLayout-X9uTKe_G.js";import{c as H,l as re,h as ie}from"./wordViewport-CUpapEuU.js";import{p as ae,a as G,d as se}from"./index-Zo4kNwk0.js";import"./index-5HADS7z4.js";import"./vendor-react-BqQX-2Je.js";import"./vendor-base-ui-CpkNeY4B.js";import"./DocumentCompareView-DNsySskw.js";import"./SearchInput-CuFr5Qt5.js";import"./SegmentedControl-CZbF1K41.js";import"./demo-data-DBxgQI_o.js";import"./useMediaQuery-Df3aZIIe.js";import"./minus-CyYEq1Vj.js";import"./file-text-CtoKrkGW.js";import"./purify.es-OCMfzXPk.js";function O(t,r){var e;const i=r?.status!=="invalid"&&!r?.budgetExceeded?r:void 0,o=(f,u)=>f&&f>=1440&&f<=65535?f/15:u,n=o(i?.pageWidthTwips,t.width),m=o(i?.pageHeightTwips,t.height),{top:s,right:l,bottom:p,left:h,gutter:v}=(e=i?.marginsTwips)!==null&&e!==void 0?e:{},a=(f,u)=>f==null||!Number.isFinite(f)?Math.min(72,u/8):Math.abs(f)/15,d=[a(s,m),a(p,m)],c=[a(l,n),a(h,n)+a(v??0,n)];d[0]+d[1]>m-48&&d.fill(a(void 0,m)),c[0]+c[1]>n-48&&c.fill(a(void 0,n));const g=[d[0],c[0],d[1],c[1]];return{width:n,height:m,padding:g.map(f=>f+"px").join(" ")}}function le(t){const r=[];let e=0;for(const[i,o]of t.entries()){i>=e&&r.push([]),r[r.length-1].push(o);for(const n of Array.from(o.cells))e=Math.max(e,n.rowSpan===0?t.length:i+n.rowSpan)}return r}var T=t=>Number.parseFloat(t)||0;function de(t,r,e,i){var o,n;const m=t.ownerDocument,s=m.createTreeWalker(t,4),l=m.createRange(),p=[],h=t.getBoundingClientRect().top,v=T(m.defaultView.getComputedStyle(t).lineHeight);let a=r-e;for(;s.nextNode();){const d=s.currentNode,c=f=>(l.setStart(d,f),l.setEnd(d,f+1),l.getBoundingClientRect());let g=0;for(;g<d.length;){let f=d.length;for(;g<f;){const w=g+f>>>1,y=c(w),M=Math.max(0,v-y.height/i)/2;(y.bottom-h)/i+M<=a?g=w+1:f=w}if(g===d.length)break;const u=c(g),x=(u.top-h)/i-Math.max(0,v-u.height/i)/2;if(x<=((n=(o=p[p.length-1])===null||o===void 0?void 0:o.top)!==null&&n!==void 0?n:0)+1)break;p.push({node:d,offset:g,top:x}),a=x+r,g++}}return p}function ce(t,r){const e=t.ownerDocument.createRange();if(r.offset===0){let o=r.node;for(;o.parentNode&&o.parentNode!==t&&!o.previousSibling;)o=o.parentNode;e.setStartBefore(o)}else e.setStart(r.node,r.offset);e.setEnd(t,t.childNodes.length);const i=t.cloneNode(!1);return i.style.textIndent="0",i.style.marginTop="0",i.append(e.extractContents()),i}function me(t,r){const e=t.ownerDocument.defaultView,i=e.getComputedStyle(t),o=r-T(i.paddingTop)-T(i.paddingBottom)-T(i.borderTopWidth)-T(i.borderBottomWidth),n=t.getBoundingClientRect().width/T(i.width)||1,m=Array.from(t.children,a=>{const d=a,c=e.getComputedStyle(d);return{block:d,before:T(c.marginTop),after:T(c.marginBottom),height:d.getBoundingClientRect().height/n,keepNext:c.breakAfter==="avoid"}}),s=[[]];let l=s[0],p=0,h=0;const v=()=>{l.length&&(l=[],s.push(l),p=h=0)};for(const[a,d]of m.entries()){const{block:c,before:g,after:f,height:u,keepNext:x}=d,w=m[a+1],y=x&&w?Math.max(f,w.before)+w.height:0,M=Math.max(g,h);if(y&&g+u+y<=o&&p+M+u+y>o&&v(),u>o&&c.matches("p.msdoc-paragraph")){const k=de(c,o,g,n);if(k.length){v(),l.push({block:c});for(const C of k)v(),l.push({block:c,cut:C});p=u-k[k.length-1].top,h=f;continue}}if(u+g>o&&c.matches("table.msdoc-table")){const k=c;let C;for(const b of le(Array.from(k.rows))){const S=b.reduce((z,P)=>z+P.getBoundingClientRect().height/n,0);p+(C?0:Math.max(g,h))+S>o&&(v(),C=void 0),C||(C={block:c,rows:[]},l.push(C),p+=Math.max(g,h));for(const z of b)C.rows.push(z);p+=S}if(C){h=f;continue}}p+Math.max(g,h)+u>o&&v(),l.push({block:c}),p+=Math.max(g,h)+u,h=f}return s}function ue({block:t,rows:r}){if(!r)return t;const e=t.cloneNode(!1);for(const o of Array.from(t.children))o.tagName==="COLGROUP"&&e.append(o.cloneNode(!0));const i=e.createTBody();for(const o of r)i.append(o);return e}function pe(t){const r=t.map(i=>{const o=i.firstElementChild,n=Number(i.dataset.msdocPageHeight);return{page:i,root:o,parts:me(o,n)}}),e=[];for(const{page:i,root:o,parts:n}of r){if(n.length<2){e.push(i);continue}for(let s=n.length-1;s>=0;s--){const l=n[s][0];l?.cut&&(l.block=ce(l.block,l.cut))}const m=i.ownerDocument.createDocumentFragment();for(const s of n){const l=i.cloneNode(!1),p=o.cloneNode(!1);for(const h of s)p.append(ue(h));l.append(p),e.push(l),m.append(l)}i.replaceWith(m)}return e}function j(t,r){let e=0,i=t.length;for(;e+1<i;){const o=e+i>>>1;t[o].getBoundingClientRect().top<=r?e=o:i=o}return e}function he(t,r){if(!t.scrollTop||!r.length)return;const e=t.getBoundingClientRect().top+t.clientTop,i=r[j(r,e)],o=i.getBoundingClientRect();if(!o.height)return;const n=(e-o.top)/o.height;return()=>{const m=i.getBoundingClientRect();t.scrollTop+=m.top-e+m.height*n}}function ge(t,r){const e=Y({host:t,renderer:"office-word-binary",scrollTarget:t}),i=t.ownerDocument.defaultView;let o=!1,n=0,m,s;const l=(a=e.provider.getState())=>{var d;const c=r();if(!c.length)return a;const g=t.getBoundingClientRect().top+Math.min(100,t.clientHeight/4);s?.top!==t.scrollTop&&(s=void 0);const f=t.scrollTop>0&&t.scrollTop+t.clientHeight>=t.scrollHeight-1,u=(d=s?.index)!==null&&d!==void 0?d:f?c.length-1:j(c,g);return{...a,page:u+1,pageCount:c.length}},p=a=>{const d=r();if(!d.length){m=a;return}m=void 0;const c=Math.min(d.length,Math.max(1,Math.trunc(a)))-1,g=d[c].getBoundingClientRect().top-t.getBoundingClientRect().top;t.scrollTop=c===0?0:t.scrollTop+g-t.clientTop,s={index:c,top:t.scrollTop}};t.dataset.viewerViewStateProvider="doc";const h=te(),v=e.provider.subscribe(a=>{m!=null&&r().length&&p(m),h.emit({...a,state:l()})});return ee(t,{getState:l,fit:e.provider.fit,subscribe(a){const d=h.subscribe(a),c=i.requestAnimationFrame(()=>{o||a(I(l()))});return()=>{i.cancelAnimationFrame(c),d()}},async applyState(a,d={}){var c,g;const f=++n,u=a.pageCount&&a.pageCount!==r().length&&a.scroll&&Number.isFinite(a.scroll.topRatio),x=u?{...a,scroll:{...a.scroll,top:void 0}}:a;if(m=s=void 0,await e.provider.applyState(x,{...d,notify:!1}),o||f!==n)return l();!u&&a.page!=null&&Number.isFinite(a.page)&&(!a.scroll||l().page!==a.page)&&p(a.page);const w=l();if(d.notify!==!1){const y=I(w,{action:(c=d.action)!==null&&c!==void 0?c:"restore",source:(g=d.source)!==null&&g!==void 0?g:"api"});h.emit(y)}return w}}),()=>{o=!0,m=s=void 0,v(),e.destroy()}}var F={width:794,height:1123},B=.24,D=3,_=.15,fe=`
.msdoc-stage{
  box-sizing:border-box;
  min-height:100%;
  padding:32px 24px 48px;
  background:var(--file-viewer-render-surface-background,#ececec);
  display:flex;
  flex-direction:column;
  align-items:center;
  gap:24px;
}
.msdoc-page{
  width:min(100%,794px);
  box-sizing:border-box;
}
.msdoc-page > .msdoc-root{
  box-sizing:border-box;
  width:100%;
  max-width:none;
  min-height:1123px;
  padding:clamp(24px,7%,96px) clamp(20px,6%,88px);
  background:#fff;
  border:1px solid #d9d9d9;
  box-shadow:0 1px 3px rgba(0,0,0,0.08), 0 12px 32px rgba(0,0,0,0.12);
  overflow-wrap:anywhere;
}
/* 表格不能沿用正文的 anywhere 断词，否则旧 DOC 的列宽和单元格内容会被过度压缩。 */
.msdoc-page .msdoc-table{
  display:table;
  width:auto;
  max-width:100%;
  table-layout:fixed;
  border-collapse:collapse;
  border-spacing:0;
}
.msdoc-page .msdoc-table tbody,
.msdoc-page .msdoc-table tr{
  width:auto;
}
.msdoc-page .msdoc-cell{
  min-width:1.5em;
  padding:4px 6px;
  vertical-align:top;
  word-break:normal;
  overflow-wrap:normal;
  white-space:normal;
}
.msdoc-page .msdoc-cell .msdoc-paragraph{
  margin:0 0 4px;
  word-break:normal;
  overflow-wrap:break-word;
}
.msdoc-page .msdoc-cell .msdoc-paragraph:last-child{
  margin-bottom:0;
}
.msdoc-page .msdoc-cell span{
  white-space:normal;
}
/* Preserve inline Word spacing. Body text needs more leading than dense table cells. */
.msdoc-page > .msdoc-root[data-msdoc-flow]{
  line-height:1.4;
}
.msdoc-page > .msdoc-root[data-msdoc-flow] > .msdoc-paragraph{
  line-height:1.5;
}
.msdoc-page > .msdoc-root[data-msdoc-flow] > :last-child{
  margin-bottom:0!important;
}
.msdoc-page .msdoc-page-break{
  display:none;
}
[data-viewer-theme='dark'] .msdoc-stage{
  background:var(--file-viewer-render-surface-background,#111827);
}
[data-viewer-theme='dark'] .msdoc-page > .msdoc-root{
  color-scheme:dark;
  background:#161b22;
  border-color:rgba(139,148,158,.24);
  color:#e6edf3;
  box-shadow:0 18px 44px rgba(0,0,0,.36);
}
[data-viewer-theme='dark'] .msdoc-page > .msdoc-root span[style*='color:#000000']{
  color:#e6edf3!important;
}
[data-viewer-theme='dark'] .msdoc-page .msdoc-link{
  color:#58a6ff;
}
[data-viewer-theme='dark'] .msdoc-page .msdoc-attachment{
  border-color:rgba(139,148,158,.3);
  background:#21262d;
  color:#58a6ff;
}
@media (prefers-color-scheme:dark){
  [data-viewer-theme='system'] .msdoc-stage{
    background:var(--file-viewer-render-surface-background,#111827);
  }
  [data-viewer-theme='system'] .msdoc-page > .msdoc-root{
    color-scheme:dark;
    background:#161b22;
    border-color:rgba(139,148,158,.24);
    color:#e6edf3;
    box-shadow:0 18px 44px rgba(0,0,0,.36);
  }
  [data-viewer-theme='system'] .msdoc-page > .msdoc-root span[style*='color:#000000']{
    color:#e6edf3!important;
  }
  [data-viewer-theme='system'] .msdoc-page .msdoc-link{
    color:#58a6ff;
  }
  [data-viewer-theme='system'] .msdoc-page .msdoc-attachment{
    border-color:rgba(139,148,158,.3);
    background:#21262d;
    color:#58a6ff;
  }
}
@media (max-width: 860px){
  .msdoc-stage{
    padding:16px 12px 24px;
    gap:16px;
  }
  .msdoc-page{
    width:100%;
  }
  .msdoc-page > .msdoc-root{
    min-height:auto;
    padding:24px 20px;
    box-shadow:none;
  }
}
`,ve=`
.msdoc-zoom-viewer{
  box-sizing:border-box;
  height:100%;
  overflow:auto;
  background:var(--file-viewer-render-surface-background,#ececec);
}
[data-viewer-theme='dark'] .msdoc-zoom-viewer{
  background:var(--file-viewer-render-surface-background,#111827);
}
@media (prefers-color-scheme:dark){
  [data-viewer-theme='system'] .msdoc-zoom-viewer{
    background:var(--file-viewer-render-surface-background,#111827);
  }
}
.msdoc-zoom-viewer .msdoc-stage{
  min-width:max-content;
}
.msdoc-zoom-viewer .msdoc-page{
  position:relative;
  max-width:none;
  overflow:visible;
}
.msdoc-zoom-viewer .msdoc-page > .msdoc-root{
  position:absolute;
  top:0;
  left:50%;
  width:${F.width}px;
  max-width:none;
  margin:0;
  transform-origin:top center;
}
`,be=t=>t.ownerDocument.defaultView;function we(t,r,e){var i,o;const{layoutPages:n,html:m,parsed:s}=r,l=t.document,p=l.createElement("div");p.className="msdoc-stage";let h=e?O(F):void 0;const v=u=>{const x=u??h,w=l.createElement("section");w.className="msdoc-page";const y=l.createElement("div");return y.className="msdoc-root",x&&(u||(y.dataset.msdocFlow=""),w.dataset.msdocPageWidth=String(x.width),w.dataset.msdocPageHeight=String(x.height),y.style.width=x.width+"px",y.style.minHeight=x.height+"px",y.style.padding=x.padding),w.append(y),p.append(w),y};if(n?.length&&n.every(u=>H(u.width)&&H(u.height))){for(const u of n)v({...u,padding:"0"}).append(G(u.html,t));return{stage:p,measure:!1}}e&&(p.lang="");const a=G(m,t),d=a.childNodes.length,c=e?(i=s?.pageSections)!==null&&i!==void 0?i:[]:[],g=new Map(c.map(({blockIndex:u,section:x})=>[u,x]));g.has(0)&&(h=O(F,g.get(0)));let f=v();for(const[u,x]of Array.from(a.childNodes).entries()){if(x.nodeType!==1){f.append(x);continue}const w=x,y=u&&s?.blocks.length===d?g.get(u):void 0;if(y){const M=O(F,y),k=M.width!==h?.width||M.height!==h.height||M.padding!==h.padding;h=M,(k||y.breakKind!==0)&&(f.hasChildNodes()||(o=f.parentElement)===null||o===void 0||o.remove(),f=v())}if(w.style.breakBefore==="page"&&f.hasChildNodes()&&(f=v()),w.classList.contains("msdoc-paragraph")){for(const M of Array.from(w.querySelectorAll(".msdoc-page-break"))){const k=l.createRange();k.setStart(w,0),k.setEndBefore(M);const C=w.cloneNode(!1);C.append(k.extractContents()),C.hasChildNodes()&&f.append(C),M.remove(),f=v()}if(!w.hasChildNodes())continue}f.append(w)}return{stage:p,measure:e}}function L(t){const r=Number(t.dataset.msdocPageWidth),e=Number(t.dataset.msdocPageHeight);return H(r)&&H(e)?{width:r,height:e}:F}function xe(t){const r=t.cloneNode(!0);return r.classList.remove("msdoc-zoom-viewer"),r.querySelectorAll("style[data-msdoc-zoom]").forEach(e=>e.remove()),r.querySelectorAll(".msdoc-stage, .msdoc-page, .msdoc-root").forEach(e=>{e.style.height="auto",e.style.maxHeight="none",e.style.overflow="visible",e.style.transform="none"}),r.querySelectorAll(".msdoc-page").forEach((e,i)=>{const o=L(e);e.dataset.viewerPrintPageIndex=String(i),oe(e,o,{heightMode:"min"}),e.style.position="relative",e.style.width=q(o.width),e.style.maxWidth="none",e.style.margin="0 auto 18px";const n=e.querySelector(".msdoc-root");n&&(n.style.position="relative",n.style.top="auto",n.style.left="auto",n.style.width=q(o.width),n.style.maxWidth="none",n.style.minHeight=q(o.height),n.style.height="auto",n.style.transform="none",n.style.transformOrigin="top left",n.style.boxShadow="none",n.style.border="0",n.style.overflow="visible")}),r.innerHTML}function ye(t){var r;const e=Array.from(t.querySelectorAll(".msdoc-stage > .msdoc-page")),i=e.map(L),o=e.length>0&&e.every((n,m)=>{const s=n.firstElementChild;return s?.hasAttribute("data-msdoc-flow")&&s.scrollHeight<=Math.ceil(i[m].height)});return ne({selector:".viewer-export-content .msdoc-page",...(r=i[0])!==null&&r!==void 0?r:F,pages:i,heightMode:o?"fixed":"min"})}function ke(t,r,e,i){let o=Array.from(r.children);if(!o.length)return()=>{};t.classList.add("msdoc-zoom-viewer");const n=be(t),m=n?.ResizeObserver,s=t.ownerDocument.createElement("style");s.dataset.msdocZoom="true",s.textContent=ve,t.prepend(s);const l=K();let p=0,h=1,v=1,a=1;const d=b=>ie(b,B,D);let c=!1;const g=()=>{var b;const S=c&&i?he(t,o):void 0;if(!c){if(e){if(!(!((b=o[0].firstElementChild)===null||b===void 0)&&b.getClientRects().length))return;o=pe(o)}for(const[N,A]of o.entries())A.dataset.pageNumber=String(N+1),A.dataset.viewerAnchorId="msdoc-page-"+(N+1),A.firstElementChild&&k?.observe(A.firstElementChild);c=!0}let z=v,P=a,E=!1;const $=Math.max(t.clientWidth-48,120);o.map(N=>{const A=N.firstElementChild,R=L(N);return{page:N,root:A,rootWidth:A.offsetWidth||R.width,rootHeight:Math.max(A.scrollHeight,A.offsetHeight,R.height)}}).forEach(({page:N,root:A,rootWidth:R,rootHeight:U})=>{const Z=Math.min(1,Math.max(B,$/R)),W=d(Z*h);E||(z=W,P=Z,E=!0),A.style.transform=`translateX(-50%) scale(${W})`,N.style.width=`${Math.ceil(Math.max(R*W,120))}px`,N.style.height=`${Math.ceil(U*W)}px`}),E&&(S?.(),v=z,a=P,l.emit())},f=()=>{if(!n){g();return}n.cancelAnimationFrame(p),p=n.requestAnimationFrame(()=>{g()})},u=()=>({scale:v,label:`${Math.round(v*100)}%`,canZoomIn:v<D,canZoomOut:v>B,canReset:h!==1,minScale:B,maxScale:D}),x=b=>(H(b)&&(h=b,n?.cancelAnimationFrame(p),g()),u()),w=b=>H(b)?x(d(b)/a):u(),y=()=>{var b;const S=(b=o[0])===null||b===void 0?void 0:b.querySelector(".msdoc-root");return!S?.offsetWidth||!S.offsetHeight?null:{width:S.offsetWidth,height:Math.max(S.scrollHeight,S.offsetHeight)}},M=b=>{var S,z;const P=y(),E=re(t,b);if(!P||!E)return{applied:!1,mode:b.mode,resize:b.resize,source:b.source,reason:"unmeasurable",provider:"zoom"};const $=b.mode==="auto"?"width":b.mode,V=Q({mode:$,viewportWidth:E.width,viewportHeight:E.height,contentWidth:P.width,contentHeight:P.height,minScale:(S=b.minScale)!==null&&S!==void 0?S:B,maxScale:(z=b.maxScale)!==null&&z!==void 0?z:D});if(!V||!H(V))return{applied:!1,mode:b.mode,resize:b.resize,source:b.source,reason:"unmeasurable",provider:"zoom"};const N=w(V);return{applied:!0,mode:b.mode,resize:b.resize,scale:N.scale,source:b.source,provider:"zoom"}};t.dataset.viewerZoomProvider="doc",X(t,{zoomIn:()=>x((v+_)/Math.max(a,.01)),zoomOut:()=>x((v-_)/Math.max(a,.01)),resetZoom:()=>x(1),setZoom:w,fit:M,getState:u,subscribe:l.subscribe});const k=m?new m(f):null;k?.observe(t),g();const C=i?ge(t,()=>c?o:[]):void 0;return()=>{C?.(),n?.cancelAnimationFrame(p),k?.disconnect(),J(t),s.remove(),t.classList.remove("msdoc-zoom-viewer")}}async function $e(t,r,e){var i,o,n,m,s,l,p,h,v,a,d;const c=((o=(i=e?.options)===null||i===void 0?void 0:i.docx)===null||o===void 0?void 0:o.visualPagination)!==!1,g=await ae(t,{parseOptions:{includePageGeometry:c},renderOptions:{reviewMode:(s=(m=(n=e?.options)===null||n===void 0?void 0:n.docx)===null||m===void 0?void 0:m.reviewMode)!==null&&s!==void 0?s:"all",css:se(),externalLinkPolicy:(h=(p=(l=e?.options)===null||l===void 0?void 0:l.docx)===null||p===void 0?void 0:p.externalLinkPolicy)!==null&&h!==void 0?h:"block",externalResourcePolicy:(d=(a=(v=e?.options)===null||v===void 0?void 0:v.docx)===null||a===void 0?void 0:a.externalResourcePolicy)!==null&&d!==void 0?d:"block"}});return Se(g,r,e,c)}function Se(t,r,e,i=!1){var o,n,m;const s=r.ownerDocument.defaultView;if(!s)throw new Error("The DOC target must belong to a browser document");const l=r.ownerDocument.createElement("style");l.dataset.msdoc="",l.textContent=`${t.css}
${fe}`;const{stage:p,measure:h}=we(s,t,i);r.replaceChildren(l,p);const v=ke(r,p,h,!!t.parsed||i||!!(!((o=t.layoutPages)===null||o===void 0)&&o.length));return(n=e?.registerExportAdapter)===null||n===void 0||n.call(e,{includeDocumentStyles:!1,getPrintMaskPages:()=>Array.from(r.querySelectorAll(".msdoc-page")),printStyle:()=>ye(r),toHtml:()=>xe(r)}),(m=e?.registerThumbnailAdapter)===null||m===void 0||m.call(e,{getTarget:()=>r.querySelector(".msdoc-page")||r}),{$el:r,unmount(){var a,d;(a=e?.registerExportAdapter)===null||a===void 0||a.call(e,null),(d=e?.registerThumbnailAdapter)===null||d===void 0||d.call(e,null),v(),r.replaceChildren()}}}export{$e as default,Se as mountWordDocument};
