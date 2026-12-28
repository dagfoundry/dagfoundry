import "@fontsource-variable/inter/index.css";
import "@fontsource-variable/jetbrains-mono/index.css";
import "./globals.css";

export const metadata = {
  title: "DagFoundry — A YAML compiler for Apache Airflow",
  description: "Define pipelines in YAML, validate them offline, and load native Apache Airflow 3 DAGs with DagFoundry.",
  alternates: { canonical: "https://dagfoundry.com/" },
};

export default function Layout({children}: {children: React.ReactNode}) {
  return <html lang="en"><body>{children}</body></html>;
}

