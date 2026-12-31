import type { Metadata } from 'next'
import ProductSearch from './ProductSearch'

export const metadata: Metadata = {
  title: 'Compare a product · Beta',
  description: 'Test product link matching and compare saved Canadian listings and cashback terms.',
  robots: { index: false, follow: false, nocache: true },
  alternates: { canonical: null },
  referrer: 'no-referrer',
}

export default function ComparePage() {
  return <ProductSearch />
}
