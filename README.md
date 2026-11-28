# Frontend R para la api REST de publicaciones de CAMMESA

### Modo de uso:

Para obtener un catálogo de publicaciones, 
```
apiCammesa::catalogoPublicaciones()
```
devuelve un data.frame similar a este:

|id                       |nemo                         |nombre                                        |... |unificado |
|:------------------------|:----------------------------|:---------------------------------------------|:---|:---------|
|5faaa108b244d6331444031a |DATOS\_COMPLEMENTARIOS\_DTE  |Datos complementarios DTE                     |... |FALSE     |
|5faaa13db244d6331444031c |PARTE\_POST\_OPERATIVO\_UNIF |Parte de Control Post-Operativo Unificado     |... |TRUE      |
|5faaa13db244d6331444031d |PARTE\_POST\_OPERATIVO       |Parte de Control Post-Operativo               |... |FALSE     |
|5faaa13db244d6331444031f |PARTE\_POST\_OPERATIVO\_COMP |Parte de Control Post-Operativo - Complemento |... |FALSE     |
|...                      |...                          |...                                           |... |...       |

<br />

Para consultar y opcionalmente descargar documentos adjuntos a las publicaciones:

- Ejemplo: Busca publicaciones indicadas (nemo) en el rango de fechas junio-diciembre 2026, descarga sólo documentos que ya no se encontraban en la carpeta de descarga. 
```
result <- apiCammesa::findDocumentosByNemo(
  nemo = c("DTE_EMISION", "DATOS_COMPLEMENTARIOS_DTE", "DTE_ANEXO", "DTE_COMPL"),
  folder = "carpeta/descarga",
  download.policy = "missing.only",
  fechadesde = "2026-06-01", fechahasta = "2026-12-31"
)
```
El resultado de la búsqueda (tanto documentos descargados como no descargados) se devuelve en "result".

Si no se especifica uno, automáticamente se crea un directorio caché donde se descargan todas las publicaciones.

