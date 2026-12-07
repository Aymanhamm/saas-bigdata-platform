import "./globals.css";

export const metadata = { title: "SaaS Analytics — Big Data", description: "KPI temps réel et analyse de graphes par tenant" };

export default function RootLayout({ children }) {
  return (
    <html lang="fr">
      <body>
        <header>
          <strong>SaaS Analytics</strong>
          <nav>
            <a href="/">Commandes (batch + streaming)</a>
            <a href="/graph">Graphe multi-tenant</a>
          </nav>
        </header>
        <main>{children}</main>
      </body>
    </html>
  );
}
