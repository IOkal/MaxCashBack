'use client'

import { useState } from 'react'
import StoreLogo from '@/components/StoreLogo'
import PortalBadge from '@/components/PortalBadge'
import ProductArt from './ProductArt'
import { catalogue, compare, lookup, snapshot, type Listing, type Product, type Stock } from './catalogue'

type Row = ReturnType<typeof compare>['online'][number]
const stockLabels: Record<Stock, string> = {
  delivery: 'Delivery listed', check: 'Check delivery', sold: 'Sold out online',
  local: 'Select stores only', lead: 'Sale page only',
}
const money = (cents: number) => '$' + (cents / 100).toLocaleString('en-CA', { minimumFractionDigits: 2, maximumFractionDigits: 2 })
const textLink = 'font-medium text-mcb-accent-ink underline decoration-mcb-accent/50 underline-offset-4 hover:decoration-current'
const primary = 'rounded-lg bg-mcb-ink px-4 py-2.5 text-sm font-medium text-white hover:bg-mcb-accent-ink cursor-pointer'
const cols = 'grid grid-cols-[1fr_auto_16px] items-center gap-x-3 gap-y-2 px-4 py-4 sm:px-5 md:grid-cols-[1.4fr_0.8fr_1fr_0.8fr_16px]'

function Offer({ row, fromLink, onPrice }: {
  row: Row, fromLink: boolean, onPrice: (value?: number) => void
}) {
  const { listing, terms, best, price, net, excluded, ranked, override } = row
  const [error, setError] = useState(false)
  return (
    <details className="group border-t border-mcb-line bg-white first:border-t-0">
      <summary className={cols + ' cursor-pointer list-none hover:bg-mcb-bg [&::-webkit-details-marker]:hidden'}>
        <div className="flex items-center gap-2.5">
          <StoreLogo name={listing.store} size={34}/>
          <div>
            <div className="text-sm font-semibold">{listing.store}</div>
            <div className="mt-0.5 text-xs text-mcb-ink-soft">
              {override !== undefined ? 'Your price' : stockLabels[listing.stock]}
              {fromLink && <span className="font-medium text-mcb-accent-ink"> · Your link</span>}
            </div>
          </div>
        </div>
        <div className="col-start-1 row-start-2 text-sm tabular-nums md:col-auto md:row-auto md:text-right">
          <span className="text-xs text-mcb-ink-soft md:hidden">Price </span>
          {price === null ? '—' : money(price)}
        </div>
        <div className="col-span-2 row-start-2 text-right text-[13px] md:col-auto md:row-auto">
          {best ? <>
            <span className="font-semibold text-mcb-accent-ink">{money(row.cashback)} · {best.percent}%</span>
            <span className="block text-xs text-mcb-ink-soft">{best.portal}</span>
          </> : excluded ? <>
            <span className="font-medium text-red-800">Excluded</span>
            <span className="block text-xs text-mcb-ink-soft">{terms.length === 1 ? terms[0].portal : terms.length + ' portals'}</span>
          </> : <span className="text-amber-800">{terms.length ? 'Check stock first' : 'Unconfirmed'}</span>}
        </div>
        <div className="col-start-2 row-start-1 text-right font-semibold tabular-nums md:col-auto md:row-auto">
          {ranked && net !== null ? <>{money(net)}<span className="block text-xs font-normal text-mcb-ink-soft md:hidden">Est. net</span></> :
            <span className="text-xs font-medium text-mcb-ink-soft">Unranked</span>}
        </div>
        <svg viewBox="0 0 20 20" aria-hidden="true" className="w-4 text-mcb-ink-soft group-open:rotate-180" fill="none" stroke="currentColor" strokeWidth="1.8">
          <path d="m4 7 6 6 6-6"/>
        </svg>
      </summary>
      <div className="border-t border-mcb-line bg-mcb-bg px-4 py-4 text-[13px] leading-relaxed sm:px-5">
        {listing.note && <p className="mb-3">{listing.note}</p>}
        {terms.map(term => (
          <div key={term.portal} className="mb-3 flex items-start gap-3">
            <PortalBadge name={term.portal} size={28}/>
            <div>
              <a className={textLink} href={term.url} target="_blank" rel="noopener noreferrer">{term.portal} ↗</a>
              <span className="ml-2 font-medium">{term.status === 'excluded' ? 'Excluded' : term.percent + '% estimate'}</span>
              <p className="text-mcb-ink-soft">{term.reason}</p>
            </div>
          </div>
        ))}
        {!terms.length && <p className="mb-2">We have no verified cashback rate for this listing. No reward was deducted.</p>}
        {best && <p className="mb-3">For cashback, start on the portal and verify its latest terms before adding items. Use one portal per order.</p>}
        <a href={listing.url} target="_blank" rel="noopener noreferrer" className={textLink}>
          Check {listing.store} {listing.stock === 'lead' ? 'sale page' : 'listing'} ↗
        </a>
        <span className="ml-2 text-xs text-mcb-ink-soft">Direct links don’t activate cashback.</span>
        {row.editable && (
          <form className="mt-4 border-t border-mcb-line pt-3" onSubmit={event => {
            event.preventDefault()
            const input = String(new FormData(event.currentTarget).get('price')).trim()
            if (!/^\d{1,5}([.]\d{1,2})?$/.test(input) || Number(input) <= 0) {
              setError(true)
              return
            }
            setError(false)
            onPrice(Math.round(Number(input) * 100))
          }}>
            <div className="mb-2 font-medium">Can you get this model delivered from {listing.store} directly?</div>
            <div className="flex flex-wrap items-center gap-2">
              <label className="flex items-center gap-1 rounded-lg border border-mcb-line bg-white px-3 text-base">
                $<input name="price" aria-label={'Price at ' + listing.store} inputMode="decimal" required
                  className="w-24 py-2" defaultValue={((price ?? 0) / 100).toFixed(2)} />
              </label>
              <button className={primary}>Confirm price &amp; delivery</button>
              {override !== undefined && <button type="button" className={textLink + ' cursor-pointer'} onClick={() => onPrice()}>Reset</button>}
            </div>
            {error && <p role="alert" className="mt-1 text-red-800">Enter a positive CAD price with up to two decimal places.</p>}
            <p className="mt-2 text-xs text-mcb-ink-soft">Before shipping and tax. Changes only affect your comparison.</p>
          </form>
        )}
      </div>
    </details>
  )
}

function Comparison({ product, source }: { product: Product, source?: Listing }) {
  const [sort, setSort] = useState<'net' | 'cash' | 'price'>('net')
  const [prices, setPrices] = useState<Record<string, number>>({})
  const { online, other } = compare(product, prices, sort)
  const earns = online.some(row => row.cashback > 0)
  const phone = product.kind === 'phone'
  const offer = (row: Row) => (
    <Offer key={row.listing.store + ':' + row.override} row={row} fromLink={source === row.listing} onPrice={value => {
      const next = { ...prices }
      if (value === undefined) delete next[row.listing.store]
      else next[row.listing.store] = value
      setPrices(next)
    }}/>
  )
  return (
    <section className="mx-auto max-w-[1060px] px-4 py-7 sm:px-8">
      <div className="flex flex-wrap items-center justify-between gap-4">
        <div className="flex items-center gap-4">
          <div className="w-[76px] shrink-0 rounded-2xl bg-gradient-to-br from-[#f1f8f6] to-[#c9e2dc] p-1 sm:w-24">
            <ProductArt kind={product.kind}/>
          </div>
          <div aria-live="polite">
            <p className="text-xs font-medium text-mcb-accent-ink">
              {source ? 'Matched from ' + source.store : 'Beta example'}{!phone && ' · ' + product.model}
            </p>
            <h2 className="my-1 font-serif text-[32px] leading-none tracking-tight sm:text-[40px]">{product.name}</h2>
            <p className="text-xs text-mcb-ink-soft sm:text-sm">{product.variant}</p>
          </div>
        </div>
        {online.length > 1 && <label className="text-sm text-mcb-ink-soft">Sort by
          <select value={sort} onChange={e => setSort(e.target.value as typeof sort)} className="ml-2 rounded-lg border border-mcb-line bg-white p-2 text-mcb-ink">
            <option value="net">Lowest net cost</option>
            <option value="price">Lowest price</option>
            {earns && <option value="cash">Most cashback</option>}
          </select>
        </label>}
      </div>
      <div className="my-5 flex flex-wrap items-center justify-between gap-2 rounded-xl bg-mcb-accent-soft px-4 py-3.5 text-[13px] text-mcb-accent-ink" role="status">
        <span>{phone ? 'Rakuten excludes this model at Apple Canada.' :
          earns ? 'Estimated cashback uses the best single qualifying portal in the snapshot.' :
          'No confirmed cashback for this model. Only listed prices count.'}</span>
        <span className="font-medium">Snapshot · {snapshot}</span>
      </div>
      {online.length > 0 && <>
        <h3 className="mb-2 font-serif text-2xl">Delivery at time of check</h3>
        <div className="overflow-hidden rounded-xl border border-mcb-line">
          <div className={cols + ' hidden bg-mcb-bg text-right text-[10px] uppercase tracking-wider text-mcb-ink-soft md:grid md:py-3'}>
            <span className="text-left">Store</span><span>Price</span><span>Cashback</span><span>Est. net</span>
          </div>
          {online.map(offer)}
        </div>
      </>}
      {other.length > 0 && <>
        <h3 className="mb-2 mt-6 font-serif text-2xl">{phone ? 'Portal terms' : 'Other listings'}</h3>
        {other.some(row => row.editable) && <p className="mb-3 text-sm text-mcb-ink-soft">Open a “Check delivery” row to confirm a price and add it to the comparison.</p>}
        <div className="overflow-hidden rounded-xl border border-mcb-line">{other.map(offer)}</div>
      </>}
      <p className="mt-4 text-xs leading-relaxed text-mcb-ink-soft">
        {phone ? 'Open the row for the source terms.' : 'Open a store to see the evidence or confirm a delivery price. CAD before shipping and tax.'}
        {' '}Historical sample only. Check current stock, prices and portal terms before shopping.
      </p>
      <a className={textLink + ' mt-5 inline-block text-sm'} href={'mailto:help@maxcashback.ca?subject=' + encodeURIComponent('Product beta feedback · ' + product.name)}>Send beta feedback →</a>
    </section>
  )
}

export default function ProductSearch() {
  const [query, setQuery] = useState('')
  const [match, setMatch] = useState<ReturnType<typeof lookup>>({ product: catalogue[0], source: undefined })
  function search(text: string) {
    setQuery(text)
    setMatch(lookup(text))
  }

  return <>
    <section className="border-b border-mcb-line bg-white">
      <div className="mx-auto max-w-[1060px] px-4 py-8 sm:px-8 sm:py-10">
        <p className="flex items-center gap-2 text-xs font-medium uppercase tracking-wider text-mcb-accent-ink">
          <span className="h-2 w-2 rounded-full bg-mcb-accent"/> Product search · Beta
        </p>
        <h1 className="mt-3 font-serif text-[clamp(38px,5vw,58px)] leading-[1.06] tracking-tight">
          Where should you <em className="text-mcb-accent-ink">buy it?</em>
        </h1>
        <p className="mt-2 text-sm text-mcb-ink-soft sm:text-base">Paste a Canadian product link or model number. This beta compares four saved products, without live store searches.</p>
        <form className="mt-5 flex items-center gap-2 rounded-xl border-[1.5px] border-mcb-ink bg-mcb-bg p-1.5 focus-within:ring-2 focus-within:ring-mcb-accent" onSubmit={event => {
          event.preventDefault()
          search(query)
        }}>
          <svg aria-hidden="true" className="ml-2 hidden w-5 shrink-0 sm:block" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8">
            <path d="M10 13a5 5 0 0 0 7 .1l4-4a5 5 0 0 0-7-7l-2 2M14 11a5 5 0 0 0-7-.1l-4 4a5 5 0 0 0 7 7l2-2"/>
          </svg>
          <input type="search" required aria-label="Product URL or model number" value={query} onChange={event => setQuery(event.target.value)}
            placeholder="Product URL or model number" autoComplete="off" spellCheck={false} maxLength={4096}
            className="min-w-0 flex-1 px-2 py-2 text-base outline-none" />
          <button className={primary + ' sm:px-6 sm:py-3'}>Compare</button>
        </form>
        <div className="mt-3 flex flex-wrap items-center gap-2">
          <span className="mr-1 text-xs text-mcb-ink-soft">Try a link</span>
          {catalogue.map(product => <button key={product.model} onClick={() => search(product.listings[0].url)}
            className="cursor-pointer rounded-full border border-mcb-line bg-white px-3 py-1.5 text-xs hover:border-mcb-accent hover:text-mcb-accent-ink">{product.name}</button>)}
        </div>
      </div>
    </section>
    {match ? <Comparison key={match.product.model} product={match.product} source={match.source}/> :
      <section role="status" className="mx-auto max-w-[1060px] px-4 py-10 sm:px-8">
        <h2 className="font-serif text-3xl">We couldn’t match this listing.</h2>
        <p className="mt-2 max-w-xl text-sm leading-relaxed text-mcb-ink-soft">This test covers selected links from Best Buy, Staples, Walmart, Shoppers Drug Mart, Bass Electronics, SharkNinja and Apple Canada. Try an example above or enter a model like AF141C.</p>
        <p className="mt-4 text-sm">Your link stays in this browser. We didn’t contact the store.</p>
      </section>}
  </>
}
