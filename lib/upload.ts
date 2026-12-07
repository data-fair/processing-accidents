import fs from 'fs-extra'
import path from 'path'
import { promisify } from 'util'
import FormData from 'form-data'
import type { AxiosInstance } from 'axios'
import type { ProcessingContext } from '@data-fair/lib-common-types/processings.js'
import type { ProcessingConfig } from '#types/processingConfig/index.ts'
import { OUTPUT_FILE } from './process.ts'
import schema from './schema.json' with { type: 'json' }

const DESCRIPTION = `Ce jeu de données est construit à partir des [bases de données annuelles des accidents corporels de la circulation routière](https://www.data.gouv.fr/datasets/53698f4ca3a729239d2036df/), depuis 2005. Ces accidents sont survenus sur une voie ouverte à la circulation publique, impliquent au moins un véhicule et ont fait au moins une victime ayant nécessité des soins. Les informations sont saisies par l'unité des forces de l'ordre (police, gendarmerie…) intervenue sur le lieu de l'accident, dans le bulletin d'analyse des accidents corporels. L'ensemble de ces bulletins forme le fichier national dit « fichier BAAC », administré par l'Observatoire national interministériel de la sécurité routière (ONISR).

Il recense les accidents impliquant au moins un engin de mobilité légère :

- vélo ;
- vélo à assistance électrique (VAE) ;
- engin de déplacement personnel à moteur (EDPM : trottinette électrique, gyroroue, hoverboard…) ;
- engin de déplacement personnel sans moteur (trottinette, roller, skate…).

La colonne « Type d'engin » indique sur lequel circulait la victime.

Les données source sont réparties en 4 fichiers par année. Elles sont regroupées ici dans un seul fichier où chaque ligne correspond à une personne circulant sur l'un de ces engins. Un même accident peut donc occuper plusieurs lignes, par exemple si plusieurs personnes étaient sur le même vélo (siège enfant) ou si plusieurs engins sont impliqués. Certains champs d'origine sont omis, d'autres sont calculés, et les codes sont remplacés par leur libellé dans le dictionnaire des variables.`

export const displayBytes = (aSize: number): string => {
  aSize = Math.abs(parseInt(String(aSize), 10))
  if (aSize === 0) return '0 octets'
  const def: [number, string][] = [[1, 'octets'], [1000, 'ko'], [1000 * 1000, 'Mo'], [1000 * 1000 * 1000, 'Go'], [1000 * 1000 * 1000 * 1000, 'To'], [1000 * 1000 * 1000 * 1000 * 1000, 'Po']]
  for (let i = 0; i < def.length; i++) {
    if (aSize < def[i][0]) return (aSize / def[i - 1][0]).toLocaleString() + ' ' + def[i - 1][1]
  }
  return aSize + ' octets'
}

export default async (
  processingConfig: ProcessingConfig,
  tmpDir: string,
  axios: AxiosInstance,
  log: ProcessingContext<ProcessingConfig>['log'],
  patchConfig: ProcessingContext<ProcessingConfig>['patchConfig']
): Promise<void> => {
  const formData = new FormData()

  if (processingConfig.datasetMode === 'update') {
    await log.step('Mise à jour du jeu de données')
  } else {
    formData.append('schema', JSON.stringify(schema))
    formData.append('title', processingConfig.datasetTitle || 'Accidents des mobilités légères')
    formData.append('summary', 'Victimes des accidents corporels de la route circulant à vélo, à vélo à assistance électrique ou en trottinette et autres engins de déplacement personnel, en France depuis 2005.')
    formData.append('description', DESCRIPTION)
    formData.append('keywords', JSON.stringify(['accidents', 'sécurité routière', 'BAAC', 'mobilités légères', 'micromobilité', 'vélo', 'VAE', 'trottinette', 'EDP', 'EDPM']))
    await log.step('Création du jeu de données')
  }

  const filePath = path.join(tmpDir, OUTPUT_FILE)
  formData.append('file', fs.createReadStream(filePath), { filename: OUTPUT_FILE })

  const contentLength = await promisify(formData.getLength).call(formData)
  await log.info(`Chargement de (${displayBytes(contentLength)})`)

  const datasetId = processingConfig.datasetMode === 'update' ? processingConfig.dataset?.id : undefined
  const dataset = (await axios({
    method: 'post',
    url: datasetId ? `api/v1/datasets/${datasetId}` : 'api/v1/datasets',
    data: formData,
    maxContentLength: Infinity,
    maxBodyLength: Infinity,
    headers: { ...formData.getHeaders(), 'content-length': contentLength }
  })).data

  if (processingConfig.datasetMode === 'update') {
    await log.info(`jeu de données mis à jour, id="${dataset.id}", title="${dataset.title}"`)
  } else {
    await log.info(`jeu de données créé, id="${dataset.id}", title="${dataset.title}"`)
    await patchConfig({ datasetMode: 'update', dataset: { id: dataset.id, title: dataset.title } })
  }
}
