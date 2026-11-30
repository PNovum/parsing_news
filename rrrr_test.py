"""Две проверки витрины: точность строк до записи и совпадение таблицы после записи."""

import numpy as np


def check_fact(fact, keys, report_date, episodes):
    """Один эпизод — свои темы, веса и секунды складываются в длительность сегмента."""
    month_start = report_date.to_period("M").start_time.date()
    topic_key = [*keys, "level1", "level2", "level3"]
    by_episode = fact.groupby(keys, dropna=False)

    assert report_date.is_month_end, "Отчётная дата должна быть концом месяца"
    assert not fact.empty, "Витрина пустая"
    assert fact["report_month"].eq(month_start).all(), "report_month не совпадает с отчётным месяцем"
    assert not fact.duplicated(topic_key).any(), "Повтор темы внутри эпизода"
    assert by_episode.ngroups == episodes, "Число эпизодов не совпадает с расчётным месяцем"
    assert fact["allocation_weight"].between(0, 1).all(), "Вес темы вне [0, 1]"
    assert fact["topic_duration"].notna().all(), "Пустая длительность темы"

    np.testing.assert_allclose(by_episode["allocation_weight"].sum(), 1)
    np.testing.assert_allclose(
        by_episode["topic_duration"].sum(),
        by_episode["handle_duration"].first(),
        rtol=0,
        atol=0.001,
    )


def check_saved(saved, expected):
    """Партиция в Iceberg совпадает с рассчитанными строками, включая повторы."""
    saved = saved.select(*expected.columns)
    assert not saved.exceptAll(expected).take(1), "В таблице есть лишние строки"
    assert not expected.exceptAll(saved).take(1), "В таблице не хватает рассчитанных строк"
