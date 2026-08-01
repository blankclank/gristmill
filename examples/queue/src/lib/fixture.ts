// Deliberately this example's own copy: an example that imports another example's
// internals stops being a thing you can read top to bottom, or lift out whole.

/** Fraction of rows the fixture makes invalid on purpose. */
const BAD = 0.001;

export const csvFeed = (origin: string, rows: number): string =>
  `${origin}/feed?rows=${rows}&bad=${BAD}&fields=` +
  "id,title,price:priceLocale,currency,stock,availability:availabilityMessy," +
  "updatedAt,img:additionalImage[3]";
