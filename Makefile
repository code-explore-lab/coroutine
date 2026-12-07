CXX := g++
CXXFLAGS := -std=c++20 -fcoroutines -Wall -Wextra -g

%: %.cpp
	$(CXX) $(CXXFLAGS) -o $@.exe $<
	./$@.exe

clean:
	rm -f *.exe