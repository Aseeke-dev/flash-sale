const { PrismaClient } = require('@prisma/client');
const prisma = new PrismaClient();

async function main() {
  const item = await prisma.item.upsert({
    where: { id: 1 },
    update: {
      name: 'Limited Edition Flash Sneaker',
      priceCents: 15000,
      stock: 500
    },
    create: {
      id: 1,
      name: 'Limited Edition Flash Sneaker',
      priceCents: 15000,
      stock: 500
    }
  });

  console.log('Seeded flash sale item:', item);
}

main()
  .catch((err) => {
    console.error(err);
    process.exit(1);
  })
  .finally(() => prisma.$disconnect());
