import type { Product } from './catalogue'

export default function ProductArt({ kind }: Pick<Product, 'kind'>) {
  if (kind === 'fryer') return (
    <svg viewBox="0 0 100 100" aria-hidden="true">
      <defs>
        <linearGradient id="body"><stop stopColor="#181b1e"/><stop offset=".3" stopColor="#494d51"/><stop offset=".92" stopColor="#292d32"/><stop offset="1" stopColor="#111415"/></linearGradient>
        <linearGradient id="steel"><stop stopColor="#a0a6ab"/><stop offset=".43" stopColor="#f6f8fa"/><stop offset="1" stopColor="#858787"/></linearGradient>
      </defs>
      <ellipse cx="51" cy="86" rx="34" ry="5" fill="#20342f" opacity=".18"/>
      <path d="M19 23Q20 13 50 13T81 23L85 67Q85 85 74 85H26Q16 85 15 67Z" fill="url(#body)"/>
      <rect x="22" y="23" width="56" height="24" rx="7" fill="#121619"/>
      <text x="50" y="36" textAnchor="middle" fontSize="9" fill="#e2fbff" fontFamily="monospace">400°</text>
      <path d="M28 30h6m32 0h6M30 41h40" stroke="#b5c2ca" strokeDasharray="4 3"/>
      <path d="M16 52h68" stroke="#090b0e" strokeWidth="2"/>
      <rect x="42" y="54" width="16" height="34" rx="6" fill="#171919"/>
      <rect x="45" y="55" width="10" height="30" rx="4" fill="url(#steel)"/>
    </svg>
  )
  if (kind === 'phone') return (
    <svg aria-hidden="true" viewBox="0 0 100 100"><g transform="rotate(12 50 50)"><rect x="28" y="9" width="44" height="83" rx="9" fill="#b07142" stroke="#864523" strokeWidth="2"/><rect x="30" y="10" width="40" height="80" rx="8" fill="#eaa365"/><rect x="31" y="12" width="38" height="26" rx="7" fill="#dc8440"/><g fill="#232129" stroke="#ffe0b6" strokeWidth="1.3"><circle cx="39" cy="19" r="5.6"/><circle cx="39" cy="31" r="5.6"/><circle cx="50" cy="25" r="5.6"/></g><circle cx="63" cy="19" r="2.5" fill="#fff4e5"/></g></svg>
  )
  return (
    <svg aria-hidden="true" viewBox="0 0 120 120">
      <defs>
        <linearGradient id="mcstem"><stop stopColor="#abb6bc"/><stop offset=".28" stopColor="#ecf1f2"/><stop offset=".52" stopColor="#fff"/><stop offset=".85" stopColor="#eef0f4"/><stop offset="1" stopColor="#a5b1b5"/></linearGradient>
        <radialGradient id="mcbud" cx=".58" cy=".2" r=".83"><stop stopColor="#fff"/><stop offset=".46" stopColor="#fbfcff"/><stop offset=".79" stopColor="#dee5e9"/><stop offset="1" stopColor="#8c9ca1"/></radialGradient>
        <filter id="mcsoft" x="-50%" y="-60%" width="210%" height="240%"><feDropShadow dx="2" dy="5" stdDeviation="3" floodColor="#244e47" floodOpacity=".24"/></filter>
        <g id="mc-ear">
          <rect x="-5" y="1" width="14" height="57" rx="7" fill="url(#mcstem)" stroke="#899298" strokeWidth=".4"/>
          <path d="M-4 54q5 3 12 0" stroke="#7b898c" strokeWidth="1.8" fill="none"/>
          <path d="M8 24C-7 20-25 13-24-3S-8-23 7-20C26-15 25 8 15 16Q9 19 8 24" fill="url(#mcbud)" stroke="#a9b3ba" strokeWidth=".45"/>
          <ellipse cx="-16" cy="-4" rx="6" ry="10" transform="rotate(14 -16 -4)" fill="#202327" stroke="#bbc7c9" strokeWidth="1.5"/>
          <rect x="3" y="-12" width="5" height="13" rx="2.5" fill="#181b1c" transform="rotate(28 5 -6)"/>
          <circle cx="3" cy="10" r="1.7" fill="#232928"/>
        </g>
      </defs>
      <g filter="url(#mcsoft)"><use href="#mc-ear" transform="translate(33 38) rotate(-15)"/><use href="#mc-ear" transform="translate(86 46) scale(-1 1) rotate(-17)"/></g>
    </svg>
  )
}
