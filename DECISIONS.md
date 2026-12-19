# Qərar jurnalı

| Qərar | Seçilən yanaşma | Alternativin rədd edilmə səbəbi |
| --- | --- | --- |
| Təkrar cəhd və gecikmə | HTTP üçün 3 saniyə timeout və ilkin cəhddən sonra ən çox 5 retry. Eksponensial gecikmə 0,4 saniyədən başlayır, 8 saniyədə məhdudlaşır. `Retry-After` daha böyükdürsə, həmin gecikmə götürülür. Sonra 0–0,25 saniyə jitter əlavə edilir. | Sabit gecikmə bir neçə klientin eyni anda təkrar sorğu göndərməsinə səbəb ola bilər. Limitsiz retry isə daimi problem baş verəndə pipeline-ı bitirməzdi. |
| HTTP və DAG retry | HTTP statusuna görə təkrar eyni səhifə üçün edilir. Airflow taskı uğursuz olduqda onu ayrıca maksimum iki dəfə, 15 saniyə fasilə ilə işə sala bilər. | Hər `429` və ya `503` üçün bütün extract taskını yenidən başladanda əvvəldən uğurla alınmış səhifələr təkrar soruşulardı. |
| İdempotentlik | Gold cədvəlində `PRIMARY KEY (sensor, day)` və parametrli `ON CONFLICT … DO UPDATE`. Günün bütün sətirləri bir SQLite tranzaksiyasında yazılır. | Sadə append təkrarlanan run zamanı dublikat qurardı. Əvvəl silib sonra əlavə etmək ayrıca commit olunarsa, iki əməliyyatın arasında günlük göstəricilər müvəqqəti itərdi. |
| Partisiyalama | Bronze `bronze/<tarix>/`, Silver `silver/day=<tarix>/` formasında saxlanılır. Silver-in gün üzrə Parquet faylı atomik əvəz olunur. | Bütün günləri bir faylda toplamaq bir günlük backfill zamanı digər günlərin məlumatını da oxumağa və yenidən yazmağa məcbur edərdi. |
| Səhifələmə | Generator `per_page=20` ilə irəliləyir və 20-dən az ölçü olan cavabdan sonra dayanır. | Səhifə sayını əvvəlcədən 5 kimi yazmaq başqa sensor sayı və ya səhifə ölçüsü üçün qeydləri ötürə bilərdi. |
