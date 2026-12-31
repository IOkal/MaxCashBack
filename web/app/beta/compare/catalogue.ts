export const snapshot = '31 Dec 2026'

export type Stock = 'delivery' | 'check' | 'local' | 'sold' | 'lead'
export type Listing = {
  store: string
  url: string
  price: number | null // CAD cents
  stock: Stock
  note?: string
}
export type Product = {
  name: string
  model: string
  variant: string
  kind: 'pods' | 'fryer' | 'phone'
  listings: Listing[]
}

// Hand-reviewed snapshots only. Each URL is a source link, never a fetch target.
export const catalogue: Product[] = [
  {
    name: 'AirPods 4', model: 'MXP63AM/A', variant: 'Apple · Standard · USB-C', kind: 'pods',
    listings: [
      { store: 'Best Buy', price: 15999, stock: 'sold',
        url: 'https://www.bestbuy.ca/en-ca/product/apple-airpods-4-in-ear-true-wireless-earbuds-with-usb-c-charging-case/18470962' },
      { store: 'Walmart', price: 12400, stock: 'delivery',
        url: 'https://www.walmart.ca/en/ip/Apple-AirPods-4/6000208407363' },
      { store: 'Bass Electronics', price: 14999, stock: 'delivery',
        url: 'https://basselectronics.ca/collections/headphones-portable-audio/products/apple-airpods-4-in-ear-true-wireless-earbuds-with-usb-c-charging-case' },
      { store: 'Staples', price: 17999, stock: 'check',
        url: 'https://www.staples.ca/products/3075972-en-apple-airpods-4' },
      { store: 'London Drugs', price: 9988, stock: 'lead',
        url: 'https://www.londondrugs.com/category/trusted-deals/c/8747',
        note: 'The deals page listed this model. The sale price and stock need a check on the product page.' },
      { store: 'Shoppers Drug Mart', price: 17999, stock: 'local',
        url: 'https://www.shoppersdrugmart.ca/apple-airpods-4-in-ear-true-wireless-earbuds-with-usb-c-charging-case/p/BB_195949688454',
        note: 'Matched by barcode 195949688454. Confirm local stock and price before travelling.' },
    ],
  },
  {
    name: 'AirPods 4 with ANC', model: 'MXP93AM/A', variant: 'Apple · Active Noise Cancellation · USB-C', kind: 'pods',
    listings: [
      { store: 'Best Buy', price: 24995, stock: 'delivery',
        url: 'https://www.bestbuy.ca/en-ca/product/apple-airpods-4-in-ear-active-noise-cancelling-true-wireless-earbuds-with-usb-c-charging-case/18470966' },
      { store: 'Staples', price: 24999, stock: 'check',
        url: 'https://www.staples.ca/products/3075974-en-apple-airpods-4-with-active-noise-cancellation' },
    ],
  },
  {
    name: 'Ninja Air Fryer Pro', model: 'AF141C', variant: '4-in-1 · 5 qt / 4.7 L', kind: 'fryer',
    listings: [
      { store: 'Walmart', price: 17998, stock: 'delivery',
        url: 'https://www.walmart.ca/en/ip/Ninja-Air-Fryer-Pro-4-in-1-AF141C/6000208015586' },
      { store: 'SharkNinja', price: 9999, stock: 'check',
        url: 'https://www.sharkninja.ca/ninja-air-fryer-pro-4-in-1/AF141C.html',
        note: 'The sale listing also showed a restock notice. Confirm delivery before comparing.' },
      { store: 'Staples', price: 17999, stock: 'check',
        url: 'https://www.staples.ca/products/3101203-en-ninja-air-fryer-pro-4-in-1-5qt-black' },
      { store: 'Best Buy', price: null, stock: 'sold',
        url: 'https://www.bestbuy.ca/en-ca/product/ninja-air-fryer-pro-4-in-1-4-7l-5qt-capacity-black/18235868' },
    ],
  },
  {
    name: 'iPhone 18 Pro', model: 'iPhone 18 Pro', variant: 'Apple · All configurations · Terms check only', kind: 'phone',
    listings: [
      { store: 'Apple Canada', price: null, stock: 'check',
        url: 'https://www.apple.com/ca/shop/buy-iphone/iphone-18-pro',
        note: 'Apple lists multiple configurations here. The model exclusion applies regardless of capacity.' },
    ],
  },
]

function listingKey(raw: string) {
  let url: URL
  try {
    url = new URL(/^https?:\/\//i.test(raw) ? raw : 'https://' + raw)
  } catch {
    return null
  }
  if (url.username || url.password || url.port) return null
  const host = url.hostname.replace(/^www\./, '')
  const path = url.pathname.toLowerCase().replace(/\/$/, '')
  // Use retailer-scoped IDs. Slugs, languages and tracking parameters may change.
  const patterns: Record<string, RegExp> = {
    'bestbuy.ca': /^\/(?:en-ca\/product|fr-ca\/produit)\/(?:[^/]+\/)?(\d+)$/,
    'staples.ca': /^\/products\/(\d+)(?:-[^/]+)?$/,
    'walmart.ca': /^\/(?:en|fr)\/ip\/(?:[^/]+\/)?(\d+)$/,
    'sharkninja.ca': /^\/[^/]+\/([a-z0-9]+)\.html$/,
    'shoppersdrugmart.ca': /^\/[^/]+\/p\/bb_(\d+)$/,
    'basselectronics.ca': /^(?:\/collections\/[^/]+)?\/products\/([^/]+)$/,
    'apple.com': /^\/ca\/shop\/buy-iphone\/(iphone-18-pro)$/,
  }
  const id = patterns[host]?.exec(path)?.[1]
  return id ? host + '/' + id : null
}

// Never match a deals page or a title-only candidate to an exact variant.
const byListing = new Map<string, { product: Product, source: Listing }>()
for (const product of catalogue) {
  for (const source of product.listings) {
    const key = listingKey(source.url)
    if (key && source.stock !== 'lead') {
      byListing.set(key, { product, source })
    }
  }
}

export function lookup(input: string) {
  const text = input.trim()
  const key = listingKey(text)
  if (key) return byListing.get(key)
  const normalized = text.toLowerCase()
  const product = catalogue.find(p => [p.model, p.name].some(s => s.toLowerCase() === normalized))
  if (product) return { product, source: undefined }
}

type Rule = { portal: string, url: string, reason: string } & (
  { status: 'excluded' } | { status: 'estimate', percent: number }
)

function rules(model: string, store: string): Rule[] {
  if (store === 'Best Buy' && ['MXP63AM/A', 'MXP93AM/A'].includes(model)) {
    return [
      { portal: 'Rakuten.ca', url: 'https://www.rakuten.ca/best-buy' },
      { portal: 'Great Canadian Rebates', url: 'https://www.greatcanadianrebates.ca/mobile/details.php?id=Best-Buy-Canada' },
      { portal: 'TopCashback', url: 'https://www.topcashback.com/best-buy-canada/' },
    ].map(portal => ({ ...portal, status: 'excluded', reason: 'Apple products are excluded.' }))
  }
  if (store === 'Apple Canada' && model === 'iPhone 18 Pro') {
    return [{ portal: 'Rakuten.ca', url: 'https://www.rakuten.ca/apple', status: 'excluded',
      reason: 'The iPhone 18 Pro is specifically excluded.' }]
  }
  if (store === 'Walmart') {
    const tcb = { portal: 'TopCashback', url: 'https://www.topcashback.com/walmart-canada/' }
    const rakuten = { portal: 'Rakuten.ca', url: 'https://www.rakuten.ca/walmart' }
    if (model === 'MXP63AM/A') return [
      { ...tcb, status: 'excluded', reason: 'Electronics are excluded.' },
      { ...rakuten, status: 'excluded', reason: 'Headphones are outside the listed paying categories.' },
    ]
    if (model === 'AF141C') return [
      { ...tcb, status: 'estimate', percent: 2, reason: 'Appliances. Start with an empty cart, no gift cards or outside coupons.' },
      { ...rakuten, status: 'estimate', percent: 1, reason: 'Appliances. Delivery only, no gift cards, e-vouchers or associate discounts.' },
    ]
  }
  if (store === 'SharkNinja' && model === 'AF141C') {
    return [{ portal: 'Rakuten.ca', url: 'https://www.rakuten.ca/shark-ninja', status: 'estimate', percent: 12,
      reason: 'Whole appliance only. Avoid gift cards and outside promo codes.' }]
  }
  return []
}

export function compare(product: Product, confirmed: Record<string, number>, sort: 'net' | 'cash' | 'price') {
  const rows = product.listings.map(listing => {
    const editable = listing.price !== null && ['delivery', 'check'].includes(listing.stock)
    const override = editable ? confirmed[listing.store] : undefined
    const price = override ?? listing.price
    const ranked = price !== null && (listing.stock === 'delivery' || override !== undefined)
    const terms = rules(product.model, listing.store)
    const estimates = terms.flatMap(rule => rule.status === 'estimate' ? [rule] : [])
    const best = ranked ? estimates.sort((a, b) => b.percent - a.percent)[0] : undefined
    const cashback = best && price !== null ? Math.round(price * best.percent / 100) : 0
    const net = price === null ? null : price - cashback
    const excluded = terms.length > 0 && terms.every(rule => rule.status === 'excluded')
    return { listing, editable, override, ranked, price, terms, best, cashback, net, excluded }
  })
  const online = rows.filter(row => row.ranked).sort((a, b) => {
    if (sort === 'cash' && a.cashback !== b.cashback) return b.cashback - a.cashback
    return sort === 'price' ? a.price! - b.price! : a.net! - b.net!
  })
  return { online, other: rows.filter(row => !row.ranked) }
}
