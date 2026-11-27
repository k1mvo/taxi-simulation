#!/usr/bin/env python3
"""
Имитационная модель СМО. Вариант 26: ИБ | ИЗ2 | ПЗ1 | Д1ОЗ3 | Д1ОО4 | Д2П2 | Д2Б3 | ОР1 | ОД2
Домен: система маршрутизации заявок сервиса заказа такси.

Режимы:
  step  - пошаговый (ОД2): таблица-календарь событий, состояние буфера, указателей, водителей
  auto  - автоматический (ОР1): сводная таблица результатов
  sweep - перебор конфигураций (для экономического обоснования)
"""
import argparse
import csv
import heapq
import random

ARRIVAL, FINISH = "ARRIVAL", "FINISH"


# ----------------------------------------------------------------- данные
class Request:
    """Заявка на поездку."""

    def __init__(self, zone_id, seq, arrival_time):
        self._zone_id = zone_id
        self._seq = seq
        self._arrival_time = arrival_time
        self._buffer_entry_time = None
        self._buffer_order = 0
        self._service_start_time = None
        self._service_end_time = None
        self._refused = False

    # --- чтение
    @property
    def zone_id(self): return self._zone_id
    @property
    def name(self): return f"З{self._zone_id + 1}#{self._seq}"
    @property
    def arrival_time(self): return self._arrival_time
    @property
    def buffer_entry_time(self): return self._buffer_entry_time
    @property
    def buffer_order(self): return self._buffer_order

    # --- изменение состояния
    def mark_buffered(self, t, order):
        self._buffer_entry_time, self._buffer_order = t, order

    def mark_service_start(self, t): self._service_start_time = t
    def mark_service_end(self, t): self._service_end_time = t
    def mark_refused(self): self._refused = True

    # --- метрики
    def get_wait_time(self): return self._service_start_time - self._arrival_time
    def get_service_time(self): return self._service_end_time - self._service_start_time
    def get_system_time(self): return self._service_end_time - self._arrival_time


class Zone:
    """Источник (ИБ, ИЗ2): интервалы между заявками ~ Uniform(a, b)."""

    def __init__(self, zone_id, uniform_a, uniform_b, rng):
        self._id = zone_id
        self._a, self._b = uniform_a, uniform_b
        self._rng = rng
        self._generated = 0

    @property
    def id(self): return self._id

    def generate_next(self, current_time):
        self._generated += 1
        return Request(self._id, self._generated, current_time)

    def schedule_next(self, current_time):
        return current_time + self._rng.uniform(self._a, self._b)


class Driver:
    """Прибор (ПЗ1): время обслуживания ~ Exp(1/mean)."""

    def __init__(self, driver_id, service_mean, rng):
        self._id = driver_id
        self._mean = service_mean
        self._rng = rng
        self._busy = False
        self._current = None
        self._busy_time = 0.0
        self._start = 0.0

    @property
    def id(self): return self._id
    @property
    def busy_time(self): return self._busy_time
    @property
    def current_request(self): return self._current
    def is_free(self): return not self._busy

    def start_service(self, request, current_time):
        """Начать поездку, вернуть момент её окончания."""
        self._busy, self._current, self._start = True, request, current_time
        request.mark_service_start(current_time)
        return current_time + self._rng.expovariate(1.0 / self._mean)

    def finish_service(self, current_time):
        request = self._current
        request.mark_service_end(current_time)
        self._busy_time += current_time - self._start
        self._busy, self._current = False, None
        return request


# ----------------------------------------------------------------- буфер
class BufferSlot:
    def __init__(self, index):
        self.index = index
        self.request = None


class RequestBuffer:
    """Буфер с дисциплинами Д1ОЗ3 (постановка), Д1ОО4 (отказ), Д2Б3 (выбор)."""

    def __init__(self, capacity):
        self._capacity = capacity
        self._slots = [BufferSlot(i) for i in range(capacity)]
        self._select_pointer = 0          # Уб
        self._order_counter = 0
        self._last_index = None

    @property
    def select_pointer(self): return self._select_pointer
    @property
    def last_index(self): return self._last_index

    def has_free_slot(self): return any(s.request is None for s in self._slots)
    def is_empty(self): return all(s.request is None for s in self._slots)

    def place_on_free_slot(self, request, t):
        """Д1ОЗ3: первое свободное место от начала, без сдвига."""
        for slot in self._slots:
            if slot.request is None:
                self._order_counter += 1
                request.mark_buffered(t, self._order_counter)
                slot.request = request
                self._last_index = slot.index
                return slot.index
        raise RuntimeError("нет свободного места")

    def evict_newest(self):
        """Д1ОО4: выбить заявку, позже всех вставшую в буфер."""
        victim_slot = max((s for s in self._slots if s.request is not None),
                          key=lambda s: s.request.buffer_order)
        victim, victim_slot.request = victim_slot.request, None
        self._last_index = victim_slot.index
        return victim

    def select_by_ring(self):
        """Д2Б3: поиск занятой ячейки по кольцу от Уб, Уб -> следующая позиция."""
        for k in range(self._capacity):
            i = (self._select_pointer + k) % self._capacity
            slot = self._slots[i]
            if slot.request is not None:
                request, slot.request = slot.request, None
                self._select_pointer = (i + 1) % self._capacity
                self._last_index = i
                return request
        return None

    def snapshot(self):
        return "[" + ", ".join(s.request.name if s.request else "-" for s in self._slots) + "]"


# ----------------------------------------------------------------- календарь, статистика, трассировка
class EventCalendar:
    def __init__(self):
        self._events, self._counter = [], 0

    def add_event(self, time, kind, ref):
        # при равенстве времён сначала освобождение водителя, потом приход заявки
        prio = 0 if kind == FINISH else 1
        self._counter += 1
        heapq.heappush(self._events, (time, prio, self._counter, kind, ref))

    def next_event(self):
        time, _, _, kind, ref = heapq.heappop(self._events)
        return time, kind, ref

    def is_empty(self): return not self._events


class Trace:
    """Журнал действий в рамках одного события (для пошагового режима)."""

    def __init__(self): self.lines = []
    def add(self, text): self.lines.append(text)
    def flush(self):
        out, self.lines = "; ".join(self.lines), []
        return out


class Statistics:
    def __init__(self, n_zones, n_drivers):
        z = lambda: dict(gen=0, served=0, refused=0, wait=0.0, wait2=0.0,
                         serv=0.0, serv2=0.0, sys=0.0)
        self._zones = [z() for _ in range(n_zones)]
        self._n_drivers = n_drivers

    def register_arrival(self, r): self._zones[r.zone_id]["gen"] += 1
    def register_refusal(self, r):
        r.mark_refused()
        self._zones[r.zone_id]["refused"] += 1
    def register_service_start(self, r): pass

    def register_service_end(self, r):
        s = self._zones[r.zone_id]
        s["served"] += 1
        w, v = r.get_wait_time(), r.get_service_time()
        s["wait"] += w; s["wait2"] += w * w
        s["serv"] += v; s["serv2"] += v * v
        s["sys"] += r.get_system_time()

    def total_refused(self): return sum(z["refused"] for z in self._zones)
    def total_generated(self): return sum(z["gen"] for z in self._zones)
    def refused_per_zone(self): return [z["refused"] for z in self._zones]

    def metrics(self, drivers, total_time):
        gen = self.total_generated()
        served = sum(z["served"] for z in self._zones)
        return dict(
            gen=gen, served=served, refused=self.total_refused(),
            p_refuse=self.total_refused() / gen if gen else 0.0,
            avg_sys=sum(z["sys"] for z in self._zones) / served if served else 0.0,
            avg_wait=sum(z["wait"] for z in self._zones) / served if served else 0.0,
            utilization=sum(d.busy_time for d in drivers) / (len(drivers) * total_time) if total_time else 0.0)

    def build_summary_table(self, drivers, total_time):
        """ОР1: сводная таблица результатов."""
        def mean_var(s, key):
            n = s["served"]
            if not n: return 0.0, 0.0
            m = s[key] / n
            return m, s[key + "2"] / n - m * m
        lines = ["", "ОР1. СВОДНАЯ ТАБЛИЦА (по зонам-источникам)",
                 f"{'Зона':<6}{'Сгенер.':>9}{'Обслуж.':>9}{'Отказов':>9}{'P_отк':>8}"
                 f"{'Т_ож':>8}{'D_ож':>8}{'Т_обс':>8}{'D_обс':>8}{'Т_сист':>8}"]
        for i, s in enumerate(self._zones):
            mw, dw = mean_var(s, "wait"); ms, ds = mean_var(s, "serv")
            tsys = s["sys"] / s["served"] if s["served"] else 0.0
            p = s["refused"] / s["gen"] if s["gen"] else 0.0
            lines.append(f"{'З' + str(i + 1):<6}{s['gen']:>9}{s['served']:>9}{s['refused']:>9}"
                         f"{p:>8.3f}{mw:>8.2f}{dw:>8.2f}{ms:>8.2f}{ds:>8.2f}{tsys:>8.2f}")
        m = self.metrics(drivers, total_time)
        lines.append(f"{'ИТОГО':<6}{m['gen']:>9}{m['served']:>9}{m['refused']:>9}{m['p_refuse']:>8.3f}"
                     f"{m['avg_wait']:>8.2f}{'':>8}{'':>8}{'':>8}{m['avg_sys']:>8.2f}")
        lines += ["", "Загрузка водителей (коэффициент использования):"]
        for d in drivers:
            lines.append(f"  В{d.id + 1}: {d.busy_time / total_time:.3f}")
        lines.append(f"  среднее: {m['utilization']:.3f}      время моделирования T = {total_time:.2f}")
        return "\n".join(lines)


# ----------------------------------------------------------------- диспетчеры
class PostDispatcher:
    """Диспетчер постановки: знает только буфер, о водителях не знает."""

    def __init__(self, buffer, statistics, trace):
        self._buffer, self._stats, self._trace = buffer, statistics, trace

    def on_arrival(self, request, t):
        self._stats.register_arrival(request)
        self._trace.add(f"заявка {request.name} сгенерирована")
        if self._buffer.has_free_slot():
            idx = self._buffer.place_on_free_slot(request, t)
            self._trace.add(f"{request.name} -> буфер, слот {idx + 1} (Д1ОЗ3)")
        else:
            victim = self._handle_overflow(request, t)
            self._trace.add(f"буфер полон: выбита {victim.name} (Д1ОО4), отказ зоне З{victim.zone_id + 1}; "
                            f"{request.name} -> слот {self._buffer.last_index + 1}")

    def _handle_overflow(self, request, t):
        victim = self._buffer.evict_newest()
        self._stats.register_refusal(victim)
        self._buffer.place_on_free_slot(request, t)
        return victim


class SelectDispatcher:
    """Диспетчер выбора: Д2Б3 (заявка по кольцу) и Д2П2 (водитель по кольцу)."""

    def __init__(self, buffer, drivers, calendar, statistics, trace):
        self._buffer, self._drivers = buffer, drivers
        self._calendar, self._stats, self._trace = calendar, statistics, trace
        self._driver_pointer = 0          # Уп

    @property
    def driver_pointer(self): return self._driver_pointer

    def on_arrival_trigger(self, t): self._dispatch(t)
    def on_driver_free(self, driver_id, t): self._dispatch(t)

    def _select_free_driver_ring(self):
        n = len(self._drivers)
        for k in range(n):
            i = (self._driver_pointer + k) % n
            if self._drivers[i].is_free():
                self._driver_pointer = (i + 1) % n
                return self._drivers[i]
        return None

    def _dispatch(self, t):
        while not self._buffer.is_empty() and any(d.is_free() for d in self._drivers):
            request = self._buffer.select_by_ring()
            slot = self._buffer.last_index
            driver = self._select_free_driver_ring()
            end = driver.start_service(request, t)
            self._calendar.add_event(end, FINISH, driver)
            self._stats.register_service_start(request)
            self._trace.add(f"{request.name} выбрана из слота {slot + 1} (Д2Б3) -> водитель "
                            f"В{driver.id + 1} (Д2П2), конец поездки t={end:.2f}")


# ----------------------------------------------------------------- модель
class SimulationModel:
    def __init__(self, zones=3, drivers=2, capacity=3, a=1.0, b=5.0,
                 service_mean=3.0, requests=20, seed=42):
        rng = random.Random(seed)
        self._zones = [Zone(i, a, b, rng) for i in range(zones)]
        self._drivers = [Driver(i, service_mean, rng) for i in range(drivers)]
        self._buffer = RequestBuffer(capacity)
        self._calendar = EventCalendar()
        self._stats = Statistics(zones, drivers)
        self._trace = Trace()
        self._post = PostDispatcher(self._buffer, self._stats, self._trace)
        self._select = SelectDispatcher(self._buffer, self._drivers, self._calendar,
                                        self._stats, self._trace)
        self._limit = requests
        self._generated = 0
        self._t = 0.0
        self._step = 0
        for z in self._zones:
            self._calendar.add_event(z.schedule_next(0.0), ARRIVAL, z)

    def step(self):
        """Обработать одно событие. Вернуть строку календаря или None."""
        if self._calendar.is_empty():
            return None
        self._t, kind, ref = self._calendar.next_event()
        self._step += 1
        if kind == ARRIVAL:
            request = ref.generate_next(self._t)
            self._generated += 1
            label = f"приход {request.name}"
            self._post.on_arrival(request, self._t)
            self._select.on_arrival_trigger(self._t)
            if self._generated < self._limit:
                self._calendar.add_event(ref.schedule_next(self._t), ARRIVAL, ref)
        else:
            request = ref.finish_service(self._t)
            self._stats.register_service_end(request)
            label = f"конец В{ref.id + 1}"
            self._trace.add(f"водитель В{ref.id + 1} завершил {request.name}")
            self._select.on_driver_free(ref.id, self._t)
        return dict(n=self._step, t=self._t, event=label, actions=self._trace.flush(),
                    buffer=self._buffer.snapshot(),
                    ub=self._buffer.select_pointer + 1, up=self._select.driver_pointer + 1,
                    drivers=" ".join(f"В{d.id + 1}:{d.current_request.name if d.current_request else 'св.'}"
                                     for d in self._drivers),
                    refused=self._stats.total_refused())

    # --- ОД2
    def run_step_mode(self, pause=True, export=None):
        print("ОД2. ПОШАГОВЫЙ РЕЖИМ. Вариант 26: ИБ|ИЗ2|ПЗ1|Д1ОЗ3|Д1ОО4|Д2П2|Д2Б3|ОР1|ОД2")
        print(f"Зон: {len(self._zones)}, водителей: {len(self._drivers)}, "
              f"буфер: {len(self._buffer._slots)} мест, заявок: {self._limit}")
        head = f"{'№':>3} {'t':>7}  {'Событие':<12} {'Буфер':<22} {'Уб':>2} {'Уп':>2}  {'Водители':<24} {'Отк':>3}"
        print(head); print("-" * len(head))
        rows = []
        while True:
            row = self.step()
            if row is None:
                break
            rows.append(row)
            print(f"{row['n']:>3} {row['t']:>7.2f}  {row['event']:<12} {row['buffer']:<22} "
                  f"{row['ub']:>2} {row['up']:>2}  {row['drivers']:<24} {row['refused']:>3}")
            print(f"      └ {row['actions']}")
            if pause:
                if input("      [Enter - шаг, q - до конца] ").strip().lower() == "q":
                    pause = False
        if export:
            with open(export, "w", newline="", encoding="utf-8-sig") as f:
                w = csv.DictWriter(f, fieldnames=list(rows[0].keys()), delimiter=";")
                w.writeheader(); w.writerows(rows)
            print(f"\nКалендарь событий сохранён: {export}")
        print(self._stats.build_summary_table(self._drivers, self._t))

    # --- ОР1
    def run_auto_mode(self):
        while self.step() is not None:
            pass
        print(self._stats.build_summary_table(self._drivers, self._t))
        return self._stats.metrics(self._drivers, self._t)


# ----------------------------------------------------------------- перебор конфигураций
def sweep(args):
    print("ЭКОНОМИЧЕСКОЕ ОБОСНОВАНИЕ: сравнение конфигураций")
    print(f"Доход с заявки = {args.income}, стоимость водителя за ед. времени = {args.driver_cost}, "
          f"заявок = {args.requests}")
    head = (f"{'Вод.':>4} {'Буфер':>5} {'P_отк':>7} {'Загр.':>7} {'Т_сист':>7} "
            f"{'Прибыль/ед.вр.':>15}  Ограничения (P<=10%, загр.>=0.9)")
    print(head); print("-" * len(head))
    best = None
    for m in range(1, args.max_drivers + 1):
        for k in args.buffers:
            model = SimulationModel(args.zones, m, k, args.a, args.b, args.service, args.requests, args.seed)
            while model.step() is not None:
                pass
            r = model._stats.metrics(model._drivers, model._t)
            profit = (r["served"] * args.income - m * args.driver_cost * model._t) / model._t
            ok = r["p_refuse"] <= 0.10 and r["utilization"] >= 0.90
            flag = "OK" if ok else ("P_отк<=10%" if r["p_refuse"] <= 0.10 else "-")
            print(f"{m:>4} {k:>5} {r['p_refuse']:>7.3f} {r['utilization']:>7.3f} "
                  f"{r['avg_sys']:>7.2f} {profit:>15.2f}  {flag}")
            if r["p_refuse"] <= 0.10 and (best is None or profit > best[0]):
                best = (profit, m, k)
    if best:
        print(f"\nЛучшая по прибыли среди конфигураций с отказом <=10%: водителей={best[1]}, буфер={best[2]}")


def main():
    ap = argparse.ArgumentParser(description="СМО, вариант 26 (такси)")
    ap.add_argument("mode", choices=["step", "auto", "sweep"])
    ap.add_argument("--zones", type=int, default=3, help="число зон (источников)")
    ap.add_argument("--drivers", type=int, default=2, help="число водителей (приборов)")
    ap.add_argument("--buffer", type=int, default=3, help="ёмкость буфера")
    ap.add_argument("--a", type=float, default=1.0, help="Uniform: нижняя граница интервала")
    ap.add_argument("--b", type=float, default=5.0, help="Uniform: верхняя граница интервала")
    ap.add_argument("--service", type=float, default=3.0, help="среднее время поездки (Exp)")
    ap.add_argument("--requests", type=int, default=None, help="число заявок (step: 20, auto/sweep: 5000)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--no-pause", action="store_true", help="step: без остановок")
    ap.add_argument("--export", help="step: сохранить календарь событий в CSV")
    ap.add_argument("--max-drivers", type=int, default=6)
    ap.add_argument("--buffers", type=int, nargs="+", default=[2, 5, 10])
    ap.add_argument("--income", type=float, default=10.0, help="sweep: доход с обслуженной заявки")
    ap.add_argument("--driver-cost", type=float, default=1.0, help="sweep: стоимость водителя за ед. времени")
    args = ap.parse_args()
    if args.requests is None:
        args.requests = 20 if args.mode == "step" else 5000

    if args.mode == "sweep":
        sweep(args)
        return
    model = SimulationModel(args.zones, args.drivers, args.buffer, args.a, args.b,
                            args.service, args.requests, args.seed)
    if args.mode == "step":
        model.run_step_mode(pause=not args.no_pause, export=args.export)
    else:
        model.run_auto_mode()


if __name__ == "__main__":
    main()
