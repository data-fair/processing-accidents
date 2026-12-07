// Dataset metadata written by every run, worded after the data-fair agent guidelines for summaries,
// descriptions and search terms (no counts or values that change with the data)
// https://github.com/data-fair/data-fair/blob/master/ui/src/composables/dataset/agent-summary-tools.ts
// https://github.com/data-fair/data-fair/blob/master/ui/src/composables/dataset/agent-description-tools.ts

import { LIGHT_VEHICLES } from './processFormat2021.ts'

const SOURCE_PAGE = 'https://www.data.gouv.fr/datasets/53698f4ca3a729239d2036df/'

const vehicleTypes: Record<string, { summary: string, description: string, keywords: string[], searchTerms: string[] }> = {
  1: {
    summary: 'à vélo',
    description: 'vélo',
    keywords: ['vélo', 'cyclistes'],
    searchTerms: ['bicyclette', 'cyclisme', 'deux-roues', 'aménagements cyclables', 'piste cyclable']
  },
  80: {
    summary: 'à vélo électrique',
    description: 'vélo à assistance électrique (VAE)',
    keywords: ['VAE'],
    searchTerms: ['vélo électrique', 'vélo à assistance électrique', 'aménagements cyclables']
  },
  50: {
    summary: 'sur un engin motorisé (trottinette électrique, gyroroue…)',
    description: 'engin de déplacement personnel motorisé (EDPM : trottinette électrique, gyroroue, hoverboard…)',
    keywords: ['trottinette', 'EDP', 'EDPM'],
    searchTerms: ['trottinette électrique', 'gyroroue', 'monoroue', 'hoverboard', 'engin de déplacement personnel motorisé']
  },
  60: {
    summary: 'sur un engin non motorisé (trottinette, roller…)',
    description: 'engin de déplacement personnel non motorisé (trottinette, roller, skate…)',
    keywords: ['trottinette', 'EDP'],
    searchTerms: ['roller', 'skateboard', 'engin de déplacement personnel']
  }
}

const unique = <T>(values: T[]): T[] => [...new Set(values)]

const joinWithOr = (items: string[]): string => {
  return items.length > 1 ? items.slice(0, -1).join(', ') + ' ou ' + items[items.length - 1] : items[0]
}

export const datasetMetadata = (keptTypes: Set<string>, years: number[], department?: string) => {
  const types = [...LIGHT_VEHICLES].filter(t => keptTypes.has(t)).map(t => vehicleTypes[t])
  const excluded = [...LIGHT_VEHICLES].filter(t => !keptTypes.has(t)).map(t => vehicleTypes[t])
  const firstYear = years[0]
  const lastYear = years[years.length - 1]
  const place = department ? `dans le département ${department}` : 'en France'

  const summary = `Victimes des accidents corporels de la route survenus ${place} depuis ${firstYear} alors qu'elles circulaient ${joinWithOr(types.map(t => t.summary))}, avec le lieu, les conditions de circulation, la gravité des blessures et les autres véhicules impliqués.`

  const content = types.length > 1
    ? [
        'Une ligne correspond à une personne qui circulait sur l\'un des engins suivants au moment de l\'accident :',
        '',
        ...types.map(t => `- ${t.description}`),
        ''
      ]
    : [`Une ligne correspond à une personne qui circulait ${types[0].summary} au moment de l'accident.`, '']
  if (types.length > 1) content.push('La colonne **Type d\'engin** indique lequel.', '')
  if (excluded.length) {
    content.push(`Les personnes circulant sur un autre engin (${excluded.map(t => t.description.replace(/ \(.*\)$/, '')).join(', ')}) ne figurent pas dans ce jeu. Ces engins apparaissent seulement parmi les autres véhicules impliqués.`, '')
  }
  content.push(
    'Les colonnes sont regroupées en quatre parties :',
    '',
    '- **Accident** : date, heure, commune, département, coordonnées, luminosité, conditions atmosphériques, type d\'intersection et de collision ;',
    '- **Lieu** : catégorie de route, régime de circulation, nombre de voies, profil, tracé, état de la surface, aménagement ;',
    '- **Victime** : gravité des blessures, sexe, âge, motif du déplacement, équipements de sécurité ;',
    '- **Véhicule** : obstacle heurté, point de choc, manœuvre, ainsi que la catégorie, la manœuvre et le nombre des autres véhicules impliqués.'
  )

  const description = [
    '## Présentation',
    '',
    `Ce jeu de données est construit à partir des [bases de données annuelles des accidents corporels de la circulation routière](${SOURCE_PAGE}) publiées par l'Observatoire national interministériel de la sécurité routière (ONISR). Un accident corporel survient sur une voie ouverte à la circulation publique, implique au moins un véhicule et fait au moins une victime ayant nécessité des soins. Pour chaque accident, les forces de l'ordre intervenues sur place (police, gendarmerie) remplissent un bulletin d'analyse. L'ensemble de ces bulletins forme le fichier national des accidents corporels, dit « fichier BAAC ».`,
    '',
    '## Contenu',
    '',
    ...content,
    '',
    '## Notes d\'utilisation',
    '',
    '- Un même accident occupe plusieurs lignes quand plusieurs personnes sont concernées (siège enfant, groupe de cyclistes…). Pour compter des accidents plutôt que des victimes, utilisez la colonne **Identifiant de l\'accident**.',
    '- Les piétons heurtés ne figurent pas dans le jeu.',
    '- Les codes de la source sont affichés avec leur libellé, repris du dictionnaire des variables de l\'ONISR.',
    '- Les équipements de sécurité ne sont pas saisis de la même manière avant et après 2019 : comparez cette colonne avec prudence entre ces deux périodes.',
    '- L\'ONISR publie les données d\'une année à l\'automne de l\'année suivante.'
  ].join('\n')

  const keywords = unique([
    'accidents de la route', 'sécurité routière', 'accidentologie', 'BAAC',
    ...(types.length > 1 ? ['mobilités légères', 'micromobilité'] : []),
    ...types.flatMap(t => t.keywords)
  ])
  // a single text field (max 1000 characters), one term per line
  const searchTerms = unique([
    'accidents de la circulation', 'insécurité routière', 'victimes', 'blessés', 'tués', 'mortalité routière',
    'gravité des accidents', 'ONISR', 'Observatoire national interministériel de la sécurité routière',
    'bulletin d\'analyse des accidents corporels', 'mobilité douce', 'mobilités actives',
    ...types.flatMap(t => t.searchTerms)
  ]).join('\n')

  return {
    summary,
    description,
    keywords,
    searchTerms,
    license: { title: 'Licence Ouverte / Open Licence', href: 'https://www.etalab.gouv.fr/licence-ouverte-open-licence' },
    origin: SOURCE_PAGE,
    creator: 'Observatoire national interministériel de la sécurité routière (ONISR)',
    spatial: department ? `Département ${department}` : 'France',
    temporal: { start: `${firstYear}-01-01`, end: `${lastYear}-12-31` },
    frequency: 'annual'
  }
}
