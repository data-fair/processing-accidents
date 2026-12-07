import fs from 'fs-extra'
import path from 'path'
import { pipeline } from 'stream/promises'
import iconv from 'iconv-lite'
import type { AxiosInstance } from 'axios'
import type { ProcessingContext } from '@data-fair/lib-common-types/processings.js'
import type { ProcessingConfig } from '#types/processingConfig/index.ts'
import { isStopped } from './process.ts'

// data.gouv redirects renamed datasets and static files, context.axios follows none by default
const externalOptions = { maxRedirects: 5, timeout: 5 * 60 * 1000 }

const sourceFileUrls = async (urlSource: string, axios: AxiosInstance): Promise<string[]> => {
  const resources: { url: string }[] = (await axios.get(urlSource, externalOptions)).data.resources
  return resources.map(r => r.url).filter(url =>
    url.includes('csv') &&
    (
      (url.includes('vehicules') && !url.includes('immatricules')) ||
      url.includes('usagers') ||
      url.includes('lieux') ||
      url.includes('caracteristiques') ||
      url.includes('carcteristiques') || // 2021 and 2022 file names
      url.includes('caract') // file names since 2023
    )
  )
}

export default async (processingConfig: ProcessingConfig, dir: string, axios: AxiosInstance, log: ProcessingContext<ProcessingConfig>['log']): Promise<void> => {
  await log.step('Listing the source files')
  const urls = await sourceFileUrls(processingConfig.url ?? '', axios)
  await log.info(`Files to download: ${urls.length}`)
  await log.step('Downloading the files')
  await log.task('Download')
  await log.progress('Download', 0, urls.length)

  for (let i = 0; i < urls.length; i++) {
    if (isStopped()) return
    const url = urls[i]

    let fileName = path.parse(new URL(url).pathname).name + '.csv'
    if (fileName.includes('_')) {
      fileName = fileName.replace('_', '-')
    }
    // 2021 and 2022 file names
    if (fileName.includes('carcteristiques-')) {
      fileName = fileName.replace('carcteristiques-', 'caracteristiques-')
    }
    // file names since 2023
    if (fileName.includes('caract-')) {
      fileName = fileName.replace('caract-', 'caracteristiques-')
    }
    const file = path.join(dir, fileName)
    if (await fs.pathExists(file)) {
      await log.warning(`File ${file} already exists`)
    } else {
      const res = await axios.get(url, { ...externalOptions, responseType: 'stream' })
      // creating empty file before streaming seems to fix some weird bugs with NFS
      await fs.ensureFile(file)
      await log.info(`Downloading ${fileName}`)
      await pipeline(res.data, iconv.decodeStream('iso-8859-1'), fs.createWriteStream(file))

      // the 2022 file names its id column differently
      if (fileName === 'caracteristiques-2022.csv') {
        const fileContent = await fs.readFile(file, 'utf-8')
        await fs.writeFile(file, fileContent.replace('"Accident_Id"', '"Num_Acc"'), 'utf-8')
      }
    }

    await log.progress('Download', i + 1, urls.length)
  }
}
