import "./globals.css";
import Header from "@/components/Header";
import Footer from "@/components/Footer";
import { getSession } from "@/lib/session";

export const metadata = {
  title: { default: "UNIT", template: "%s · UNIT" },
  description: "Fantasy-style betting leagues with fake units. No real money.",
};

export default async function RootLayout({ children }) {
  const session = await getSession();
  return (
    <html lang="en">
      <body>
        <Header userName={session?.name} />
        {children}
        <Footer />
      </body>
    </html>
  );
}
