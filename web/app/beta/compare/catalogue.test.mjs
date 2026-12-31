import assert from 'node:assert/strict'
import test from 'node:test'
import { catalogue, lookup, compare } from './catalogue.ts'

test('every indexed URL resolves back to its model and store without tracking parameters', () => {
  for (const product of catalogue) for (const listing of product.listings) {
    if (listing.stock === 'lead') continue
    const match = lookup(listing.url + '?utm_campaign=example#details')
    assert.equal(match.product, product)
    assert.equal(match.source, listing)
  }
})

test('variant and retailer IDs are distinct even when slugs or languages change', () => {
  assert.equal(lookup('bestbuy.ca/fr-ca/produit/ecouteurs/18470966').product.model, 'MXP93AM/A')
  assert.equal(lookup('https://www.staples.ca/products/3075972-en-apple-airpods-4').product.model, 'MXP63AM/A')
  assert.equal(lookup(' mxp63am/a ').product, catalogue[0])
  for (const bad of ['AirPods', 'https://www.bestbuy.ca/en-ca/product/open-box/19200127',
    'https://bestbuy.ca.example.org/en-ca/product/test/18470962', 'https://www.staples.ca/products/18470962',
    'https://www.londondrugs.com/category/trusted-deals/c/8747', 'https://example.org/?id=AF141C', '']) {
    assert.equal(lookup(bad), undefined)
  }
})

test('brand exclusions and local, sold out or unverified stock never generate estimates', () => {
  const result = compare(catalogue[0], { 'Best Buy': 1, 'London Drugs': 1, 'Shoppers Drug Mart': 1 }, 'net')
  assert.deepEqual(result.online.map(r => r.listing.store), ['Walmart', 'Bass Electronics'])
  assert.equal(result.online[0].excluded, true)
  assert.equal(result.online[0].net, result.online[0].price)
  assert.equal(result.other.find(row => row.listing.store === 'Best Buy').terms.length, 3)
  assert.equal(compare(lookup('iPhone 18 Pro').product, {}, 'net').other[0].excluded, true)
})

test('apply one category rate, round cents, keep uncertain offers unranked', () => {
  const fryer = lookup('AF141C').product
  const result = compare(fryer, {}, 'net')
  assert.equal(result.online.length, 1)
  assert.equal(result.online[0].best.portal, 'TopCashback')
  assert.equal(result.online[0].cashback, 360)
  assert.equal(result.online[0].net, 17638)
  assert.ok(result.other.every(row => !row.cashback))
})

test('user-confirmed prices can change the best store without changing the saved listings', () => {
  const fryer = lookup('af141c').product
  const confirmed = { Staples: 15000, SharkNinja: 16000 }
  assert.equal(compare(fryer, confirmed, 'net').online[0].net, 14080)
  assert.equal(compare(fryer, confirmed, 'price').online[0].listing.store, 'Staples')
  assert.equal(compare(fryer, confirmed, 'cash').online[0].listing.store, 'SharkNinja')
  assert.equal(compare(fryer, {}, 'net').online.length, 1)
})
