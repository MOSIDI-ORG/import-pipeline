# Datenmodell und Erweiterung von Quellen

Diese Übersicht beschreibt das Datenmodell des Importdienstes und die von ihm verwendeten Teile des bestehenden MOSIDI-Zielschemas. Das Repository provisioniert nicht das vollständige MOSIDI-Zielschema; dieses muss im Ziel bereits vorhanden sein.

## Modell in zwei Bereichen

### Importereigener Namensraum

Der Attribut-Store und der WFS-Feature-Store legen ihre eigenen Tabellen im Schema `pipeline_meta` an. Das Schema und seine Tabellen müssen ausdrücklich provisioniert und anschließend gegen die erwartete Struktur geprüft werden. Der Code übernimmt keine unbekannten oder partiellen Tabellen automatisch; kollidierende Altobjekte im öffentlichen Namensraum werden nicht migriert oder überschrieben.

- **Attributzuordnung:** `pipeline_meta.mosidi_import_record_map` verknüpft `source_id` und stabilen `source_key` mit einer MOSIDI-Ziel-ID. Der Quellschlüssel ist je Quelle eindeutig; eine Ziel-ID kann nur einmal zugeordnet werden. Inaktive Zuordnungen bilden Tombstones ohne Ziel-ID ab.
- **Attributänderungshistorie:** `pipeline_meta.mosidi_import_change_history` protokolliert je Ereignis Quelle, Quellschlüssel, Operation (`add`, `change`, `delete`), Ziel-ID, Vorher-/Nachherzustand als JSON und Ereigniszeit. Die Zustandsbedingungen unterscheiden Hinzufügen, Ändern und Löschen.
- **WFS-Features:** `pipeline_meta.mosidi_wfs_features` speichert je Quelle einen stabilen Feature-Schlüssel, den Featurezustand als JSON und eine Geometrie in SRID 4326. `pipeline_meta.mosidi_wfs_change_history` hält analog Ereignis, Vorher-/Nachherzustand und Zeit fest. WFS-Ereignisse sind von der Attributänderungshistorie unterscheidbar.
- **Migrationseigentum:** `pipeline_meta.mosidi_import_schema_migrations` beziehungsweise die WFS-Migrationsdatenbanktabelle vermerkt die erwartete Store-Version. Unerwartete Tabellen, unvollständige Namespaces und nicht passende Strukturen führen zum Abbruch, statt stillschweigend adoptiert zu werden.
- **Gemeinde-Testziel:** Der getrennte Geometrie-Testpfad nutzt zusätzlich `mosidi_wfs_municipality` mit `registry_marker`, `geometry_owner` und `geometry_history`. Diese Historie unterscheidet die Ereignisse `claim` und `change`; der Pfad ist ausdrücklich auf geprüfte Testziele begrenzt.

Fundstellen: `src/mosidi_importservice/postgres_store.py`, `inkar_bulk_apply.py` und `wfs_feature_store.py`; Tests dazu: `tests/test_postgres_store.py`, `tests/test_inkar_bulk_apply.py`, `tests/test_wfs_feature_store.py`.

### MOSIDI-Zielmodell

Der Attribut-Store schreibt nach Prüfung in `public.dashboard_data_de`. Er verwendet die im Code abgebildeten Felder `indikator`, `kennziffer`, `wert`, `zeitbezug`, `granularity`, `source` und optional `data_type`; Zuordnungen verweisen auf die Ziel-ID `id`. Die Importlogik verlangt eindeutige fachliche Datensatzschlüssel und prüft, ob die Zielgeometrie für unterstützte räumliche Schlüssel eindeutig und gültig ist.

Das Repo erstellt weder `dashboard_data_de` noch das gesamte Zielmodell aus dem Schema-Dump. Für Brandenburg `app:gem` kann der reguläre gemeinsame Lauf fehlende Gemeindegeometrien in `public."Gemeindeebene"` einfügen und bereits vorhandene `gf=4`-Geometrien anhand des AGS weiterverwenden. Vorhandene Flächen werden dabei auch bei abweichender Quelle nicht ersetzt; der Umgang mit tatsächlichen Geometrieänderungen bleibt offen. Andere WFS-Quellen werden nicht allein durch die Ablage im Importer-Store zu MOSIDI-Anwendungsgeometrien. Andere räumliche Ebenen können durch den generischen Store abgewiesen werden.

Für den konfigurierten Berliner MSS-Layer ergänzt der reguläre WFS-Lauf fehlende
Planungsraumgeometrien in der bestehenden Tabelle `public."Planungsräume"`.
Vorhandene gültige Geometrien bleiben erhalten. Geometrieergänzung,
Referenzprüfung und Attributimport laufen in derselben Quellentransaktion;
die isolierten PostGIS-Tests mit synthetischen und geprüften echten Eingangsdaten sind im Prüfbericht vermerkt.

Für die vereinbarten Brandenburgischen Bodenrichtwerte führt der eigene Adapter die Sachwerte mit ihren referenzierten Flächen zusammen und schreibt sie in `public.mosidi_import_boris_bodenrichtwert`. Dort liegen je Objekt Geometrie, Bodenrichtwert, Stichtag und die erhaltenen Quellattribute; die Tabelle wird vom Importer nur bei passender Eigentumskennzeichnung ersetzt. Die Weitergabe an GeoServer übernimmt laut Gespräch vom 3. Dezember der Auftraggeber. Ein vollständiger Liveimport wurde isoliert geprüft; die Verwendung der Daten im Kundenziel ist damit nicht nachgewiesen.

Die fehlenden INKAR-Gemeindegeometrien können aus dem geprüften amtlichen BKG-GeoPackage für den Gebietsstand 2023 ergänzt werden. Der Import ergänzt nur fehlende Schlüssel und verändert keine vorhandene Gemeindegeometrie. Der BKG-Eingang und die Quellenlizenz sind in `THIRD_PARTY.md` dokumentiert.

Die gelieferte MOSIDI-Funktion `get_ternary_data` unterscheidet laut README nicht nach Quelle. Deshalb weist der Store gleiche Indikatoren derselben räumlichen Ebene aus verschiedenen Quellen zurück. Bei Teilupdates bleiben bereits gefüllte `wert_percentile`-Werte ein Abbruchgrund. Beim ausdrücklich vollständigen `replace_source_scope`-Austausch werden dagegen vorhandene Percentile-Werte aller INKAR-eigenen Zielzeilen in derselben Transaktion auf NULL gesetzt; Werte anderer Quellen bleiben unverändert. Die gelieferte `get_ternary_data`-Funktion berechnet `percent_rank()` aus `wert` und liest diese optionale Spalte nicht. Der Combined-/Archivimport synchronisiert INKAR-Katalogzeilen aus der validierten Stage und aktualisiert die materialisierte Sicht in derselben Transaktion. Der Zielbetrieb und konkrete Metadatenkonflikte müssen weiterhin an der tatsächlich vorgesehenen Datenbank geprüft werden.

## Schlüssel und Mapping

- **`source_id`** kennzeichnet die konfigurierte Quelle und wird bei Store-Operationen mit der aktiven Quelle abgeglichen. Der Wert sollte stabil und eindeutig für den abgestimmten Quellumfang sein.
- **WFS `source_key` / `feature_key`:** `wfs_mapping.py` bildet den Schlüssel aus den ausdrücklich konfigurierten `key_fields` in der Quellfeature-Eigenschaft. Eine flüchtige Dienst-Feature-ID ist nicht der fachliche Schlüssel. Der Code weist doppelte Schlüssel zurück. WFS-Attributzuordnungen wählen außerdem Gebietsfeld, Zeitfeld, Wertefelder, Granularität und gegebenenfalls Fehlwertregeln aus.
- **INKAR `source_key`:** `sources/inkar.py` bildet ihn aus den INKAR-Quelldimensionen `Kennziffer`, `Bereich`, `Kuerzel`, `Indikator` und `Zeitbezug`. `inkar_mapping.py` verlangt eine explizite Indikatorfeld-Auswahl und eine Zielgranularität; Schlüssel, Indikatorzuordnung und numerische Werte werden validiert.
- **Ziel-Fachschlüssel:** Der Store behandelt Werte im MOSIDI-Modell anhand von Indikator, Gebietscode (`kennziffer`), Zeitbezug, Granularität und Quelle. Die jeweilige Zuordnung von Quellschlüsseln zu Ziel-IDs wird getrennt im Ownership-Map geführt. Automatische Gleichsetzung alter Zielzeilen mit neuen Quellschlüsseln ist nicht zulässig.

Beispiele unter `examples/` zeigen unter anderem die vereinbarten WFS-Datensätze sowie Regional-CSV-Mappings. `examples/inkar_bulk.example.json` ist laut Datei nur eine Parameterillustration und wird vom CLI nicht als Konfiguration eingelesen. Die Beispiele sind vor einem Betrieb mit dem verfügbaren Datenbestand und dem Zielschema zu prüfen.

## Historie und Laufberichte

Die Stores melden Zähler für neue, geänderte und gelöschte Datensätze beziehungsweise Features und schreiben zu den jeweiligen Änderungen Ereignisse. Der reguläre gemeinsame Lauf kann WFS und eine vorbereitete INKAR-Ziel-Stage mit Quelle, Quelltyp, Status und Ergebnisdetails in einem Bericht ausweisen. Die Indikatorfeldangabe im Bericht ist eine Konfigurationsangabe, kein Nachweis der fachlichen Zuordnung. Bieterantwort 59 verlangt keine Versionierung früherer Datenstände; maßgeblich sind die Änderungszahlen im Importbericht.

Bei getrennten Quellentransaktionen kann ein Lauf teilweise committen; wenn ein Berichts- oder Verbindungsfehler eintritt, ist der tatsächliche Commitzustand zu prüfen. `README.md` beschreibt diese Grenzen. Die Einbindung und Auswertung der Berichte sind im Zielbetrieb zu prüfen.

## Eine weitere Quelle ergänzen

Für eine neue Quelle sind mindestens folgende Schritte nötig; dies beschreibt den Entwicklungsweg, keine Freigabe für einen Zielimport:

1. Quelle, Layer/Datei, Lizenz, räumliche Ebene, Quellzeitraum und fachliche Zuständigkeit festlegen. Die am 3. Dezember besprochenen Beispiele für Bodenrichtwerte, Energieportal und GDI Berlin sind in den Beispielkonfigurationen angegeben.
2. Einen dauerhaften `source_id` und stabile Quellschlüsselfelder bestimmen. Schlüssel müssen pro Quellobjekt eindeutig sein; bei Zuordnung auf ein gemeinsames Ziel muss auch die Ziel-Eindeutigkeit geprüft werden.
3. Einen Adapter/Reader und Mapping für Gebietscode, Indikator, Zeit, Granularität, Wert, Fehlwerte und Datentyp implementieren beziehungsweise konfigurieren. Die bestehenden `wfs_mapping.py`, `regional_mapping.py`, `inkar_mapping.py` und zugehörigen Quell-/Pipeline-Module sind Referenzpunkte.
4. Geografische Referenzen und vorhandene Zielgeometrien explizit prüfen. Bestehende, gemeinsam genutzte Geometrien nicht allein anhand gleicher Gebietsschlüssel ersetzen.
5. Store-Regeln, Historienereignisse, Zähler und Fehler-/Rollbackverhalten mit isolierten Tests abdecken. Anschließend den abgestimmten End-to-End-Fall im vorgesehenen Ziel gesondert nachweisen; synthetische Tests ersetzen diesen Schritt nicht.
6. Beispielkonfiguration, Betriebs-/Datenmodelldokumentation, Lizenzübersicht und den reproduzierbaren Prüfbericht aktualisieren. Den konkreten Scope, die Zielzuordnung und die Abnahme durch die THB festhalten.

## Grenzen und Referenzen

Der Stand deckt nicht automatisch jede Geometrieebene, jede Indikatorsemantik oder jede Quellenkombination ab. Gemäß der Gesprächsentscheidung werden neue INKAR-Reihen mit unterschiedlichen Kürzeln getrennt geführt; eine Zuordnung zu alten Indikatoren ist nicht erforderlich. Mit `replace_source_scope: true` ersetzt der Import den bisherigen INKAR-Quellbestand vollständig, auch dessen Kreis- und Landeswerte. Bestehende Daten anderer Quellen und gemeinsam genutzte Geometrien bleiben erhalten. Dieser Austausch und die Ergänzung der 32 Geometrien wurden im gemeinsamen Volltest isoliert geprüft. Der Nachweis im Kundenziel steht noch aus.

Fundstellen: `README.md`, `src/mosidi_importservice/postgres_store.py`, `inkar_bulk_apply.py`, `inkar_mapping.py`, `metadata_integration.py`, `wfs_mapping.py`, `wfs_feature_store.py`, `combined_pipeline.py`, sowie die passenden Tests und Beispiele unter `tests/` und `examples/`.
